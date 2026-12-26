//! The Snowflake sink's contract, driven against a fake of the Snowpipe Streaming API.
//!
//! Not named `integration_*`: it needs no container, account or environment variable, and runs on
//! every `cargo test`. A fake can do on demand what a real account cannot:
//!
//! * a `200` from `Append Rows` is *not* durability, so `flush` must keep waiting;
//! * a commit that never lands must fail the flush, or the pipeline checkpoints past rows a channel
//!   reopen would discard;
//! * `STALE_CONTINUATION_TOKEN_SEQUENCER` must reopen the channel rather than fail;
//! * a channel reopened with a committed offset token must skip the replayed rows.
//!
//! What the fake cannot prove is that the request shapes match the real service. They are pinned
//! here against the published reference.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use rustcdc::core::{Event, LogOrder, Operation, SourceMetadata, TransactionMetadata};
use rustcdc::sink::SinkAdapter as _;
use rustcdc_server::state::DurableCheckpoint;

/// Everything the fake remembers, and the knobs a test uses to steer it.
#[derive(Default)]
struct FakeState {
    /// NDJSON bodies received, in order.
    appends: Vec<String>,
    /// End offset token of each append.
    append_end_offsets: Vec<String>,
    /// What `Bulk Get Channel Status` reports as committed.
    committed_offset_token: Option<String>,
    /// The continuation token the fake currently accepts.
    continuation: String,
    /// Rejects the next N appends with `STALE_CONTINUATION_TOKEN_SEQUENCER`.
    stale_appends_remaining: u32,
    /// Such an append is one whose first answer was lost: its rows are committed already.
    stale_appends_committed: bool,
    /// Committed-status polls to serve before the commit "lands".
    commit_after_polls: u32,
    polls: u32,
    /// Never advance the committed token, whatever happens.
    never_commit: bool,
    /// Reported by the next status poll.
    rows_error_count: u64,
    /// The end offset of the last append with a rejected row.
    last_error_offset_upper_bound: Option<String>,
    /// Rejects the rows of the next append, whose offset still commits: Snowflake's
    /// `ON_ERROR = CONTINUE`.
    reject_next_append: bool,
    /// Appends after this many stay buffered: accepted, not committed.
    withhold_after_appends: Option<usize>,
    /// The first append commits only once a second one arrives.
    land_late: bool,
    /// Accepted appends that have not committed; a reopen discards them.
    buffered: Vec<(String, Option<String>)>,
    /// What the table holds: one NDJSON line per committed row.
    table: Vec<String>,
    open_calls: u32,
    token_exchanges: u32,
    /// What the sink put in `Authorization` when exchanging its credential.
    exchange_authorization: Option<String>,
    exchange_token_type: Option<String>,
    exchange_body: String,
}

type Shared = Arc<Mutex<FakeState>>;

fn lock(state: &Shared) -> std::sync::MutexGuard<'_, FakeState> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

async fn oauth_token(
    State(state): State<Shared>,
    headers: axum::http::HeaderMap,
    body: String,
) -> impl IntoResponse {
    let mut fake = lock(&state);
    fake.token_exchanges += 1;
    fake.exchange_authorization = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    fake.exchange_token_type = headers
        .get("x-snowflake-authorization-token-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    fake.exchange_body = body;
    // The real endpoint returns a bare token string, not JSON.
    (StatusCode::OK, "fake-scoped-token")
}

async fn hostname(State(_): State<Shared>) -> impl IntoResponse {
    // Deliberately echoes nothing useful: the sink must keep using the configured host when
    // the response does not name a different one.
    (StatusCode::OK, Json(serde_json::json!({ "hostname": "" })))
}

async fn open_channel(
    State(state): State<Shared>,
    Path((_db, _schema, _pipe, channel)): Path<(String, String, String, String)>,
) -> impl IntoResponse {
    let mut fake = lock(&state);
    fake.open_calls += 1;
    fake.buffered.clear();
    // A reopen mints a fresh continuation token — that is what makes the old one stale.
    fake.continuation = format!("continuation-{}", fake.open_calls);
    let committed = fake.committed_offset_token.clone();
    let continuation = fake.continuation.clone();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "next_continuation_token": continuation,
            "channel_status": {
                "database_name": "CDC",
                "schema_name": "PUBLIC",
                "pipe_name": "EVENTS_PIPE",
                "channel_name": channel,
                "channel_status_code": "ACTIVE",
                "last_committed_offset_token": committed,
                "rows_inserted": 0,
                "rows_parsed": 0,
                "rows_error_count": fake.rows_error_count,
                "last_error_offset_upper_bound": fake.last_error_offset_upper_bound,
            }
        })),
    )
}

#[derive(serde::Deserialize)]
struct AppendQuery {
    #[serde(rename = "continuationToken")]
    continuation_token: String,
    #[serde(rename = "endOffsetToken")]
    end_offset_token: Option<String>,
}

fn commit_buffered(fake: &mut FakeState) {
    for (body, end) in std::mem::take(&mut fake.buffered) {
        fake.table.extend(body.lines().map(str::to_string));
        if end.is_some() {
            fake.committed_offset_token = end;
        }
    }
}

async fn append_rows(
    State(state): State<Shared>,
    Query(query): Query<AppendQuery>,
    body: String,
) -> impl IntoResponse {
    let mut fake = lock(&state);

    if fake.stale_appends_remaining > 0 {
        fake.stale_appends_remaining -= 1;
        if fake.stale_appends_committed {
            fake.committed_offset_token = query.end_offset_token;
        }
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": "STALE_CONTINUATION_TOKEN_SEQUENCER",
                "message": "the channel was reopened by another writer",
            })),
        );
    }

    if query.continuation_token != fake.continuation {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": "STALE_CONTINUATION_TOKEN_SEQUENCER",
                "message": "continuation token does not match",
            })),
        );
    }

    if fake.land_late {
        commit_buffered(&mut fake);
    }
    fake.appends.push(body.clone());
    if std::mem::take(&mut fake.reject_next_append) {
        fake.rows_error_count += body.lines().count() as u64;
        fake.last_error_offset_upper_bound = query.end_offset_token.clone();
        fake.buffered
            .push((String::new(), query.end_offset_token.clone()));
    } else {
        fake.buffered.push((body, query.end_offset_token.clone()));
    }
    if let Some(end) = query.end_offset_token.clone() {
        fake.append_end_offsets.push(end);
    }
    fake.polls = 0;

    // A fresh continuation token per append, exactly as the real API does.
    fake.continuation = format!("{}-next", fake.continuation);
    let continuation = fake.continuation.clone();
    (
        StatusCode::OK,
        Json(serde_json::json!({ "next_continuation_token": continuation })),
    )
}

/// The real path is `…/pipes/{pipe}:bulk-channel-status` — a parameter and a literal in one
/// segment, which axum's router cannot express. The whole segment is captured instead and
/// the action split off here, so the sink still sends the exact documented URL.
async fn bulk_channel_status(
    State(state): State<Shared>,
    Path((_db, _schema, pipe_and_action)): Path<(String, String, String)>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    assert!(
        pipe_and_action.ends_with(":bulk-channel-status"),
        "the sink must call the documented bulk-channel-status action, got {pipe_and_action:?}"
    );
    let mut fake = lock(&state);
    fake.polls += 1;

    // The commit lands only after the configured number of polls — this is what makes the
    // durability wait a real wait rather than an assertion about an already-true value.
    if !fake.never_commit
        && fake.polls >= fake.commit_after_polls
        && fake
            .withhold_after_appends
            .is_none_or(|limit| fake.appends.len() <= limit)
        && (!fake.land_late || fake.appends.len() > 1)
    {
        commit_buffered(&mut fake);
    }

    let channel = body["channel_names"][0]
        .as_str()
        .unwrap_or("rustcdc")
        .to_string();
    let committed = fake.committed_offset_token.clone();
    let rows_error_count = fake.rows_error_count;
    let last_error_offset_upper_bound = fake.last_error_offset_upper_bound.clone();

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "channel_statuses": {
                channel: {
                    "channel_status_code": "ACTIVE",
                    "last_committed_offset_token": committed,
                    "rows_inserted": 0,
                    "rows_parsed": 0,
                    "rows_error_count": rows_error_count,
                    "last_error_offset_upper_bound": last_error_offset_upper_bound,
                    "last_error_message": if rows_error_count > 0 {
                        serde_json::Value::String("column TS is not a TIMESTAMP".to_string())
                    } else {
                        serde_json::Value::Null
                    },
                }
            }
        })),
    )
}

/// Start the fake on an ephemeral loopback port.
async fn start_fake(state: Shared) -> SocketAddr {
    let app = Router::new()
        .route("/oauth/token", post(oauth_token))
        .route("/v2/streaming/hostname", get(hostname))
        .route(
            "/v2/streaming/databases/{db}/schemas/{schema}/pipes/{pipe}/channels/{channel}",
            put(open_channel),
        )
        .route(
            "/v2/streaming/data/databases/{db}/schemas/{schema}/pipes/{pipe}/channels/{channel}/rows",
            post(append_rows),
        )
        .route(
            "/v2/streaming/databases/{db}/schemas/{schema}/pipes/{pipe_and_action}",
            post(bulk_channel_status),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the fake");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

fn sink_config(addr: SocketAddr) -> rustcdc_server::config::schema::SinkConfig {
    sink_config_with_auth(
        addr,
        serde_json::json!({
            "type": "key_pair",
            "private_key": include_str!("fixtures/snowflake_test_key.pem"),
        }),
    )
}

fn sink_config_with_auth(
    addr: SocketAddr,
    auth: serde_json::Value,
) -> rustcdc_server::config::schema::SinkConfig {
    serde_json::from_value(serde_json::json!({
        "type": "snowflake",
        "account_url": format!("http://127.0.0.1:{}", addr.port()),
        "user": "cdc_svc",
        "account": "myorg-myaccount",
        "auth": auth,
        "database": "CDC",
        "schema": "PUBLIC",
        "pipe": "EVENTS_PIPE",
        "channel": "rustcdc",
        "batch_max_rows": 1000,
        "commit_timeout_ms": 5000,
        "commit_poll_ms": 5,
        "request_timeout_ms": 5000,
        "max_retries": 3,
    }))
    .expect("snowflake sink config")
}

/// The `id`th change of its log.
fn event(id: u64) -> Event {
    let mut event = Event::builder("orders", Operation::Insert)
        .after(serde_json::json!({ "id": id }))
        .source(SourceMetadata::new("postgres", format!("0/{id:04X}"), id))
        .ts(1_700_000_000_000 + id)
        .schema("public")
        .primary_key(["id"])
        .build();
    let mut transaction = TransactionMetadata::new(1, 0, None);
    transaction.log_order = Some(LogOrder::new(SCOPE, [id, 0, 0, 0]));
    event.transaction = Some(transaction);
    event
}

const SCOPE: u64 = 7;

async fn build_router(addr: SocketAddr) -> rustcdc_server::pipeline::router::TableRouter {
    build_router_at(addr, &DurableCheckpoint::default()).await
}

async fn build_router_of(
    config: rustcdc_server::config::schema::SinkConfig,
) -> rustcdc_server::pipeline::router::TableRouter {
    let binding = rustcdc_server::sink::build_binding(
        &config,
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
    )
    .await
    .expect("snowflake binding");
    rustcdc_server::pipeline::router::single(binding)
}

/// A router whose sink reads `durable` as the state backend's durable checkpoint.
async fn build_router_at(
    addr: SocketAddr,
    durable: &DurableCheckpoint,
) -> rustcdc_server::pipeline::router::TableRouter {
    let binding = rustcdc_server::sink::build_binding(
        &sink_config(addr),
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20)
            .with_durable_checkpoint(durable.clone()),
    )
    .await
    .expect("snowflake binding");
    rustcdc_server::pipeline::router::single(binding)
}

/// The offset token another process of this pipeline left after sending `event(id)` from
/// `checkpoint`.
fn token(checkpoint: u64, id: u64) -> String {
    let scope = SCOPE.wrapping_mul(0x0000_0100_0000_01b3);
    format!("{checkpoint}:{:016x}:3:{scope:016x}.{id:x}.0.0.0", 1)
}

/// The checkpoint and the last change `token` names.
fn named(token: Option<&String>) -> (String, String) {
    let fields: Vec<&str> = token.expect("a token").split(':').collect();
    let order: Vec<&str> = fields[3].split('.').collect();
    (fields[0].to_string(), order[1].to_string())
}

fn at(checkpoint: u64, id: u64) -> (String, String) {
    (checkpoint.to_string(), format!("{id:x}"))
}

/// The source offsets of the rows the table holds, in commit order.
fn table_offsets(state: &Shared) -> Vec<String> {
    lock(state)
        .table
        .iter()
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).expect("json row");
            row["source"]["offset"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn offsets(ids: std::ops::RangeInclusive<u64>) -> Vec<String> {
    ids.map(|id| format!("0/{id:04X}")).collect()
}

/// One attempt at a batch, the way the run loop makes it.
async fn deliver(
    router: &mut rustcdc_server::pipeline::router::TableRouter,
    events: &[Event],
    flush_timeout_ms: u64,
) -> Result<(), rustcdc_server::error::AppError> {
    let transforms = rustcdc_server::pipeline::transform::TransformPipeline::from_config(
        Default::default(),
        Vec::new(),
    )
    .expect("pipeline");
    rustcdc_server::runtime::batch::process_batch_events(
        router,
        events,
        &transforms,
        5_000,
        flush_timeout_ms,
        None,
    )
    .await
    .map(|_| ())
}

fn rows_appended(state: &Shared) -> usize {
    lock(state)
        .appends
        .iter()
        .map(|body| body.lines().filter(|line| !line.is_empty()).count())
        .sum()
}

fn appended_offsets(state: &Shared) -> Vec<String> {
    lock(state)
        .appends
        .iter()
        .flat_map(|body| {
            body.lines()
                .filter(|line| !line.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(&line).expect("json row");
            row["source"]["offset"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

/// **The core durability property.**
///
/// `Append Rows` returning `200` means Snowflake buffered the rows. Reopening a channel
/// discards uncommitted buffered rows, so a `flush()` that returned on the append would let
/// the pipeline checkpoint past rows that vanish on the next restart.
///
/// The fake withholds the commit for several status polls; `flush()` must not return until
/// the committed offset token has actually reached the batch.
#[tokio::test]
async fn flush_waits_for_the_committed_offset_token_to_reach_the_batch() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        commit_after_polls: 4,
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    for id in 0..5 {
        router.send(&event(id)).await.expect("send");
    }
    router.flush().await.expect("flush must succeed");

    let fake = lock(&state);
    assert_eq!(fake.appends.len(), 1, "one batch, one append");
    assert!(
        fake.polls >= 4,
        "flush must have polled the channel status until the commit landed, got {} poll(s)",
        fake.polls
    );
    assert_eq!(
        named(fake.committed_offset_token.as_ref()),
        at(0, 4),
        "the committed token must name the batch's last change"
    );
}

/// A commit that never lands must **fail** the flush.
///
/// Returning success would advance the checkpoint past rows that are not durable — the
/// silent-data-loss shape this sink's whole design exists to refuse.
#[tokio::test]
async fn a_commit_that_never_lands_fails_the_flush_rather_than_advancing() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        never_commit: true,
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    router.send(&event(1)).await.expect("send");
    let started = Instant::now();
    let error = router
        .flush()
        .await
        .expect_err("a flush whose rows never commit must fail");

    assert!(
        error.to_string().contains("did not commit"),
        "the error must name the durability wait, not something incidental: {error}"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(100),
        "the flush must actually have waited"
    );
}

/// Rows Snowflake rejected server-side are not in the table, so the flush is a failure.
#[tokio::test]
async fn server_side_row_errors_fail_the_flush() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        never_commit: true,
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");
    lock(&state).rows_error_count = 2;

    router.send(&event(1)).await.expect("send");
    let error = router.flush().await.expect_err("row errors must fail");
    assert!(
        error.to_string().contains("row error"),
        "the error must name the rejected rows: {error}"
    );
}

/// A stale continuation token means another writer opened the channel. Reopen and retry —
/// failing here would stop a pipeline for something entirely recoverable.
#[tokio::test]
async fn a_stale_continuation_token_reopens_the_channel_and_retries() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        stale_appends_remaining: 1,
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    router.send(&event(7)).await.expect("send");
    router
        .flush()
        .await
        .expect("a stale sequencer must be recovered, not surfaced");

    let fake = lock(&state);
    assert_eq!(
        fake.open_calls, 2,
        "the channel must have been reopened exactly once after the stale response"
    );
    assert_eq!(fake.appends.len(), 1, "the batch must land on the retry");
}

/// **The exactly-once property.**
///
/// A crash between a committed flush and the checkpoint write leaves Snowflake ahead: its
/// token names checkpoint 10, the one the replay starts from, and three events after it.
/// The replay must skip exactly those three and deliver the rest.
#[tokio::test]
async fn a_replayed_batch_is_skipped_up_to_the_committed_offset_token() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        committed_offset_token: Some(token(10, 2)),
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let durable = DurableCheckpoint::default();
    durable.set(10);
    let mut router = build_router_at(addr, &durable).await;
    router.preflight_check().await.expect("preflight");

    for id in 0..5 {
        router.send(&event(id)).await.expect("send");
    }
    router.flush().await.expect("flush");

    assert_eq!(
        appended_offsets(&state),
        ["0/0003", "0/0004"],
        "only the events after the third are new"
    );
}

/// **The ordinary restart.**
///
/// A clean stop, or a crash after the checkpoint landed: Snowflake's token names the
/// checkpoint before the one the replay starts from, so everything the replay brings is new.
/// Matching on the event's source offset skipped every one of them, up to a million.
#[tokio::test]
async fn an_ordinary_restart_delivers_every_new_row() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        committed_offset_token: Some(token(10, 2)),
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let durable = DurableCheckpoint::default();
    durable.set(13);
    let mut router = build_router_at(addr, &durable).await;
    router.preflight_check().await.expect("preflight");

    for id in 3..5 {
        router.send(&event(id)).await.expect("send");
    }
    router.flush().await.expect("flush");

    assert_eq!(appended_offsets(&state), ["0/0003", "0/0004"]);
}

/// **Rows that share a source offset.**
///
/// A MySQL transaction's events all carry its commit position, and PostgreSQL rows of one
/// multi-insert share a change LSN. Snowflake has the first three such rows; the replay
/// skips those three and delivers the fourth, which it does not have.
#[tokio::test]
async fn rows_sharing_a_source_offset_are_told_apart() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        committed_offset_token: Some(token(10, 3)),
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let durable = DurableCheckpoint::default();
    durable.set(10);
    let mut router = build_router_at(addr, &durable).await;
    router.preflight_check().await.expect("preflight");

    for id in 1..=4 {
        let mut row = event(id);
        row.source.offset = "0/0001".to_string();
        router.send(&row).await.expect("send");
    }
    router.flush().await.expect("flush");

    assert_eq!(rows_appended(&state), 1, "Snowflake has three of the four");
}

/// Snowflake past a checkpoint newer than the pipeline's — the store was reset or restored,
/// or another pipeline writes the channel. No skip is right, so delivery stops and says so.
#[tokio::test]
async fn a_channel_ahead_of_the_checkpoint_store_is_refused() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        committed_offset_token: Some(token(50, 1)),
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let durable = DurableCheckpoint::default();
    durable.set(40);
    let mut router = build_router_at(addr, &durable).await;
    router.preflight_check().await.expect("preflight");

    let error = router
        .send(&event(1))
        .await
        .expect_err("a channel ahead of the checkpoint must not be guessed at");
    let message = error.to_string();
    assert!(
        message.contains("checkpoint 50") && message.contains("checkpoint 40"),
        "{message}"
    );
    assert_eq!(rows_appended(&state), 0);
}

/// A token this sink did not write cannot be compared, so the channel is refused at
/// preflight rather than skipped into.
#[tokio::test]
async fn a_token_this_sink_did_not_write_fails_preflight() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        committed_offset_token: Some("0/0002".to_string()),
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    let error = router
        .preflight_check()
        .await
        .expect_err("a foreign offset token must fail preflight");
    assert!(
        error.to_string().contains("sink.snowflake.channel"),
        "the error must say how to recover: {error}"
    );
}

/// A token names the checkpoint a restart would resume from.
#[tokio::test]
async fn a_token_names_the_durable_checkpoint_it_was_written_after() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let durable = DurableCheckpoint::default();
    let mut router = build_router_at(addr, &durable).await;
    router.preflight_check().await.expect("preflight");

    router.send(&event(1)).await.expect("send");
    router.send(&event(2)).await.expect("send");
    router.flush().await.expect("flush");
    // The runtime acknowledged both; the state backend made checkpoint 2 durable.
    durable.set(2);
    router.send(&event(3)).await.expect("send");
    router.flush().await.expect("flush");

    assert_eq!(
        lock(&state)
            .append_end_offsets
            .iter()
            .map(|token| named(Some(token)))
            .collect::<Vec<_>>(),
        [at(0, 2), at(2, 3)]
    );
}

/// A stale continuation token after the batch had in fact committed: the reopen shows it,
/// and the batch is not appended a second time.
#[tokio::test]
async fn a_stale_append_of_a_batch_already_committed_is_not_repeated() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    router.send(&event(7)).await.expect("send");
    {
        let mut fake = lock(&state);
        fake.stale_appends_remaining = 1;
        fake.stale_appends_committed = true;
    }
    router.flush().await.expect("flush");

    assert_eq!(rows_appended(&state), 0, "Snowflake already had the batch");
}

/// Two rows an append.
fn small_batches(addr: SocketAddr) -> rustcdc_server::config::schema::SinkConfig {
    let mut config = sink_config(addr);
    let rustcdc_server::config::schema::SinkConfig::Snowflake(snowflake) = &mut config else {
        unreachable!("a Snowflake configuration");
    };
    snowflake.batch_max_rows = 2;
    config
}

/// **A batch of several appends, retried.**
///
/// `batch_max_rows` split the batch. The first append committed, the wait for the second was
/// abandoned by the runtime's own `sink_flush_timeout_ms`, and the run loop re-sends the whole batch. No row may land twice,
/// and the replay after a crash must bring what Snowflake never got.
#[tokio::test]
async fn a_retried_batch_of_several_appends_lands_once_and_a_replay_loses_nothing() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        withhold_after_appends: Some(1),
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router_of(small_batches(addr)).await;
    router.preflight_check().await.expect("preflight");
    let batch: Vec<Event> = (1..=4).map(event).collect();

    let error = deliver(&mut router, &batch, 200)
        .await
        .expect_err("the wait for the second append is abandoned");
    assert!(error.is_recoverable(), "{error}");
    lock(&state).withhold_after_appends = None;
    deliver(&mut router, &batch, 5_000).await.expect("retry");
    assert_eq!(table_offsets(&state), offsets(1..=4));
    assert_eq!(
        named(lock(&state).committed_offset_token.as_ref()),
        at(0, 4)
    );

    // Killed before the checkpoint moved: the replay starts at checkpoint 0 and brings more.
    let mut restarted = build_router_of(small_batches(addr)).await;
    restarted.preflight_check().await.expect("preflight");
    let replay: Vec<Event> = (1..=6).map(event).collect();
    deliver(&mut restarted, &replay, 5_000)
        .await
        .expect("replay");
    assert_eq!(table_offsets(&state), offsets(1..=6));
}

/// The replay does not bring the schema change again: a new session meets the table in its new
/// shape. Every change the table lacks must still arrive.
#[tokio::test]
async fn a_replay_without_the_schema_change_loses_no_row() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");
    let mut ddl = event(0);
    ddl.op = Operation::SchemaChange;
    ddl.transaction = None;
    let mut batch = vec![ddl];
    batch.extend((1..=2).map(event));
    deliver(&mut router, &batch, 5_000).await.expect("commit");

    let mut restarted = build_router(addr).await;
    restarted.preflight_check().await.expect("preflight");
    let replay: Vec<Event> = (1..=3).map(event).collect();
    deliver(&mut restarted, &replay, 5_000)
        .await
        .expect("replay");
    assert_eq!(table_offsets(&state), offsets(0..=3));
}

/// **An append whose commit is merely late.**
///
/// The commit wait was abandoned and the rows are still in flight. Asking the channel what
/// it committed answers "nothing yet"; re-appending on that answer lands both copies. Only a
/// reopen settles it, because it discards what has not committed.
#[tokio::test]
async fn a_commit_that_lands_after_the_retry_began_is_not_doubled() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        withhold_after_appends: Some(0),
        land_late: true,
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");
    let batch: Vec<Event> = (1..=3).map(event).collect();

    deliver(&mut router, &batch, 200)
        .await
        .expect_err("the commit wait is abandoned");
    lock(&state).withhold_after_appends = None;
    deliver(&mut router, &batch, 5_000).await.expect("retry");
    assert_eq!(table_offsets(&state), offsets(1..=3));
}

/// Fails its first event, then accepts everything.
struct FailsOnce(bool);

impl rustcdc::sink::SinkAdapter for FailsOnce {
    async fn send(&mut self, _event: &Event) -> rustcdc::core::Result<()> {
        if std::mem::replace(&mut self.0, true) {
            return Ok(());
        }
        Err(rustcdc::core::Error::SourceError("connection reset".into()))
    }
    async fn flush(&mut self) -> rustcdc::core::Result<()> {
        Ok(())
    }
    async fn close(&mut self) -> rustcdc::core::Result<()> {
        Ok(())
    }
    fn name(&self) -> &str {
        "fails-once"
    }
}

/// **Another route's failure retries this sink's rows too.**
///
/// The channel is healthy and hears of no error, committed rows and buffered rows alike.
#[tokio::test]
async fn a_batch_retried_because_another_route_failed_lands_once() {
    for batch_max_rows in [2, 1000] {
        let state: Shared = Arc::new(Mutex::new(FakeState::default()));
        let addr = start_fake(Arc::clone(&state)).await;
        let binding = rustcdc_server::sink::build_binding(
            &if batch_max_rows == 2 {
                small_batches(addr)
            } else {
                sink_config(addr)
            },
            &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
        )
        .await
        .expect("snowflake binding");
        let mut router = rustcdc_server::pipeline::router::TableRouter::builder("router")
            .default(rustcdc::sink::BoxedSink::new(binding))
            .route(
                "public.audit",
                rustcdc::sink::BoxedSink::new(FailsOnce(false)),
            )
            .build()
            .expect("router");
        router.preflight_check().await.expect("preflight");
        let mut audit = event(9);
        audit.table = "audit".to_string();
        let batch = [event(1), event(2), audit, event(3)];

        deliver(&mut router, &batch, 5_000)
            .await
            .expect_err("the audit route fails");
        deliver(&mut router, &batch, 5_000).await.expect("retry");
        assert_eq!(
            table_offsets(&state),
            offsets(1..=3),
            "{batch_max_rows} rows an append"
        );
        assert_eq!(
            named(lock(&state).committed_offset_token.as_ref()),
            at(0, 3),
            "{batch_max_rows} rows an append"
        );
    }
}

/// **A rejected row is not a delivered row.**
///
/// Snowflake's committed offset token moves past rows it rejected. Reading the token alone
/// checkpoints past them; retrying skips them, because the token covers them. So the sink
/// stops, and a restart whose replay would skip them stops too.
#[tokio::test]
async fn a_row_snowflake_rejected_stops_delivery_and_stays_stopped_after_a_restart() {
    let state: Shared = Arc::new(Mutex::new(FakeState {
        reject_next_append: true,
        ..Default::default()
    }));
    let addr = start_fake(Arc::clone(&state)).await;
    let durable = DurableCheckpoint::default();
    let mut router = build_router_at(addr, &durable).await;
    router.preflight_check().await.expect("preflight");

    let error = deliver(&mut router, &[event(1)], 5_000)
        .await
        .expect_err("a rejected row must not count as delivered");
    assert!(!error.is_recoverable(), "a retry would skip it: {error}");
    assert!(error.to_string().contains("row error"), "{error}");

    let mut restarted = build_router_at(addr, &durable).await;
    restarted.preflight_check().await.expect("preflight");
    let error = deliver(&mut restarted, &[event(1), event(2)], 5_000)
        .await
        .expect_err("the replay would skip the rejected row");
    assert!(error.to_string().contains("rejected"), "{error}");

    // Once the checkpoint is past them they are history, not a reason to stop.
    durable.set(1);
    let mut later = build_router_at(addr, &durable).await;
    later.preflight_check().await.expect("preflight");
    deliver(&mut later, &[event(2)], 5_000)
        .await
        .expect("rows after the checkpoint");
}

/// An oversized row is that row's fault: with a dead-letter queue it is recorded and the
/// pipeline goes on.
#[tokio::test]
async fn an_oversized_event_is_dead_letterable() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let binding = rustcdc_server::sink::build_binding(
        &sink_config(addr),
        &rustcdc_server::sink::SinkBuildContext::new(64),
    )
    .await
    .expect("snowflake binding");
    let mut router = rustcdc_server::pipeline::router::single(binding);
    router.preflight_check().await.expect("preflight");

    let error = deliver(&mut router, &[event(1)], 5_000)
        .await
        .expect_err("over the limit");
    assert!(error.is_dead_letterable(), "{error:?}");
}

/// The body must be NDJSON: one JSON text per line, each terminated by `\n`.
///
/// The API rejects anything else, and a trailing-newline mistake is the classic way to lose
/// the last row of every batch.
#[tokio::test]
async fn the_request_body_is_newline_terminated_ndjson() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    for id in 0..3 {
        router.send(&event(id)).await.expect("send");
    }
    router.flush().await.expect("flush");

    let fake = lock(&state);
    let body = &fake.appends[0];
    assert!(
        body.ends_with('\n'),
        "every JSON text must be followed by a newline, including the last:\n{body:?}"
    );
    let lines: Vec<&str> = body.split_terminator('\n').collect();
    assert_eq!(lines.len(), 3);
    for line in lines {
        serde_json::from_str::<serde_json::Value>(line)
            .unwrap_or_else(|e| panic!("each line must be one complete JSON text: {e}\n{line}"));
    }
}

/// Closing must not drop the channel: the offset token *is* the durable record of what this
/// pipeline delivered, and dropping the channel deletes it — a restart would then re-deliver
/// everything the checkpoint had not yet covered.
#[tokio::test]
async fn closing_flushes_but_leaves_the_channel_intact() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    router.send(&event(1)).await.expect("send");
    router.close().await.expect("close must flush");

    let fake = lock(&state);
    assert_eq!(fake.appends.len(), 1, "close must flush what was buffered");
    assert_eq!(
        named(fake.committed_offset_token.as_ref()),
        at(0, 1),
        "and must wait for it to commit"
    );
}

/// **The credential must travel in `Authorization`, labelled.**
///
/// The Snowpipe Streaming reference lists only `grant_type` and `scope` in the token-exchange
/// *body*; a JWT there as an `assertion=` parameter is ignored. The
/// `X-Snowflake-Authorization-Token-Type` header names what kind it is; omit that and Snowflake
/// assumes `OAUTH` and rejects a key-pair JWT with an error about the wrong thing.
#[tokio::test]
async fn the_credential_is_sent_as_a_labelled_authorization_header() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let mut router = build_router(addr).await;
    router.preflight_check().await.expect("preflight");

    let fake = lock(&state);
    let authorization = fake
        .exchange_authorization
        .as_deref()
        .expect("the exchange must carry an Authorization header");
    assert!(
        authorization.starts_with("Bearer eyJ"),
        "a key-pair credential is a JWT in the Authorization header, not a form field: \
         {authorization}"
    );
    assert_eq!(
        fake.exchange_token_type.as_deref(),
        Some("KEYPAIR_JWT"),
        "an unlabelled credential is assumed to be OAUTH"
    );
    assert!(
        fake.exchange_body.contains("grant_type=") && fake.exchange_body.contains("scope="),
        "the body carries the grant and scope: {:?}",
        fake.exchange_body
    );
    assert!(
        !fake.exchange_body.contains("assertion="),
        "the credential must not also be in the body: {:?}",
        fake.exchange_body
    );
}

/// A programmatic access token is sent verbatim, labelled as one.
#[tokio::test]
async fn a_programmatic_access_token_is_sent_verbatim() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let config = sink_config_with_auth(
        addr,
        serde_json::json!({ "type": "programmatic_access_token", "token": "pat-secret" }),
    );
    let binding = rustcdc_server::sink::build_binding(
        &config,
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
    )
    .await
    .expect("binding");
    let mut router = rustcdc_server::pipeline::router::single(binding);
    router.preflight_check().await.expect("preflight");

    let fake = lock(&state);
    assert_eq!(
        fake.exchange_authorization.as_deref(),
        Some("Bearer pat-secret")
    );
    assert_eq!(
        fake.exchange_token_type.as_deref(),
        Some("PROGRAMMATIC_ACCESS_TOKEN")
    );
}

/// Workload identity federation: the attestation is prefixed `WIF.<PROVIDER>.` and re-read
/// from disk on every exchange, because the platform rewrites it in place.
#[tokio::test]
async fn a_workload_identity_attestation_is_prefixed_and_re_read_each_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let token_file = dir.path().join("token");
    std::fs::write(
        &token_file,
        "first-attestation
",
    )
    .expect("write token");

    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;
    let config = sink_config_with_auth(
        addr,
        serde_json::json!({
            "type": "workload_identity",
            "provider": "oidc",
            "token_file": token_file,
        }),
    );
    let binding = rustcdc_server::sink::build_binding(
        &config,
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
    )
    .await
    .expect("binding");
    let mut router = rustcdc_server::pipeline::router::single(binding);
    router.preflight_check().await.expect("preflight");

    {
        let fake = lock(&state);
        assert_eq!(
            fake.exchange_authorization.as_deref(),
            Some("Bearer WIF.OIDC.first-attestation"),
            "the attestation must be prefixed and trimmed"
        );
        assert_eq!(
            fake.exchange_token_type.as_deref(),
            Some("WORKLOAD_IDENTITY_FEDERATION")
        );
    }

    // Kubernetes rewrites a projected service-account token in place at 80 % of its
    // lifetime. A token cached at startup stops working within the hour, and the failure
    // looks like an outage rather than a stale read — so the file is re-read every time.
    std::fs::write(
        &token_file,
        "rotated-attestation
",
    )
    .expect("rotate token");
    let binding = rustcdc_server::sink::build_binding(
        &config,
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
    )
    .await
    .expect("binding");
    let mut router = rustcdc_server::pipeline::router::single(binding);
    router.preflight_check().await.expect("preflight");

    let fake = lock(&state);
    assert_eq!(
        fake.exchange_authorization.as_deref(),
        Some("Bearer WIF.OIDC.rotated-attestation"),
        "the rotated attestation must be picked up without a restart"
    );
}

/// The sink reports itself as idempotent and effectively-once, which is what lets the
/// loader accept `delivery_contract = "effectively_once"` without a Kafka transaction.
#[tokio::test]
async fn the_sink_advertises_the_contract_its_design_actually_provides() {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let addr = start_fake(Arc::clone(&state)).await;

    // On the binding, not the router: `TableRouter::name()` is the router's own label.
    let binding = rustcdc_server::sink::build_binding(
        &sink_config(addr),
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20),
    )
    .await
    .expect("snowflake binding");
    assert_eq!(binding.name(), "snowflake");

    let router = build_router(addr).await;
    assert!(
        router.idempotent_delivery_capable(),
        "resume filtering against the committed offset token is what this flag means"
    );
    assert!(
        !router.transactional_checkpoint_barrier_capable(),
        "there is no barrier here — durability comes from the commit wait, not a transaction"
    );
}
