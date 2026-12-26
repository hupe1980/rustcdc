//! Control-plane signals and their notification fan-out.
//!
//! Split out of `admin/mod.rs` on the same reasoning as `admin/tests.rs`: this is one
//! self-contained concern — the wire shapes an operator sends, the lifecycle states a
//! signal moves through, and the CloudEvents rendering that reports them — and it is the
//! part a reader most often wants to follow end to end without the health probes,
//! authentication and metrics in between.
//!
//! `super::` still resolves to `admin`, so `AdminState`'s own signal methods stay where
//! their sibling state lives and reach these types unchanged.

use axum::extract::rejection::JsonRejection;
use axum::http::header::RETRY_AFTER;

use super::*;

#[derive(Debug, Clone, Serialize)]
pub(super) struct ControlNotification {
    pub(super) id: u64,
    #[serde(with = "crate::rfc3339::serde_auto_si")]
    pub(super) at: Timestamp,
    pub(super) signal_id: String,
    pub(super) correlation_id: String,
    pub(super) action_type: String,
    pub(super) state: String,
    pub(super) traceparent: Option<String>,
    pub(super) detail: serde_json::Value,
    /// When the process that raised it started.
    #[serde(skip)]
    pub(super) run: Timestamp,
}

impl ControlNotification {
    /// Unique across restarts, which the sequence alone is not: it starts at 1 in every
    /// process, while consumers deduplicate and resume on this id.
    pub(super) fn event_id(&self) -> String {
        format!("{}-{}", self.run.as_microsecond(), self.id)
    }
}

/// The sequence in a `Last-Event-ID` this process issued. An id from before a restart names
/// nothing here, so its client gets the whole backlog.
fn resume_sequence(event_id: &str, run: Timestamp) -> Option<u64> {
    let (issued_by, sequence) = event_id.trim().split_once('-')?;
    (issued_by == run.as_microsecond().to_string())
        .then(|| sequence.parse().ok())
        .flatten()
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SignalActionType {
    LogMarker,
    ExecuteSnapshot,
    PauseSnapshot,
    ResumeSnapshot,
    StopSnapshot,
}

impl SignalActionType {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::LogMarker => "log_marker",
            Self::ExecuteSnapshot => "execute_snapshot",
            Self::PauseSnapshot => "pause_snapshot",
            Self::ResumeSnapshot => "resume_snapshot",
            Self::StopSnapshot => "stop_snapshot",
        }
    }

    pub(super) fn terminal_state(self) -> &'static str {
        match self {
            Self::LogMarker | Self::ExecuteSnapshot => "COMPLETED",
            Self::PauseSnapshot => "PAUSED",
            Self::ResumeSnapshot => "RESUMED",
            Self::StopSnapshot => "STOPPED",
        }
    }
}

/// A signal as it is sent, over HTTP and on the Kafka topic.
///
/// An unknown field is refused: a misspelled `conditions` would otherwise read a whole table.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SignalActionRequest {
    pub(super) signal_id: Option<String>,
    pub(super) correlation_id: Option<String>,
    pub(super) action_type: SignalActionType,
    pub(super) message: Option<String>,
    #[serde(default)]
    pub(super) additional_data: Option<serde_json::Value>,
    /// Fully-qualified `"schema.table"` names for `execute_snapshot`.
    #[serde(default)]
    pub(super) tables: Option<Vec<String>>,
    /// Per-table row filter for this request, keyed by `"schema.table"`.
    ///
    /// Debezium's `additional-conditions` on the same signal. Overrides
    /// `incremental_snapshot.table_conditions` for the tables it names; a table without an
    /// override keeps its configured filter, so static configuration stays meaningful.
    ///
    /// **Raw SQL, and trusted input.** It is interpolated into the chunk `SELECT`, carries
    /// the same trust level as the connection string, and is **not** a tenancy boundary.
    /// The write-scope token that reaches this endpoint is already trusted with
    /// `stop_snapshot`; treat it accordingly and do not proxy an end user's input into it.
    #[serde(default)]
    pub(super) conditions: Option<BTreeMap<String, String>>,
    /// Over HTTP, the `traceparent` header does the same.
    #[serde(default)]
    pub(super) traceparent: Option<String>,
}

/// A signal that passed every check.
#[derive(Debug, Clone)]
pub(super) struct SignalActionEnvelope {
    pub(super) signal_id: String,
    pub(super) correlation_id: String,
    pub(super) action_type: SignalActionType,
    pub(super) message: String,
    pub(super) traceparent: Option<String>,
    pub(super) additional_data: serde_json::Value,
    pub(super) tables: Vec<String>,
    pub(super) conditions: BTreeMap<String, String>,
    pub(super) actor_source_ip: String,
    pub(super) actor_token_id: &'static str,
}

impl SignalActionEnvelope {
    /// Check a request; `default_id` names one sent without a `signal_id`.
    pub(super) fn new(
        request: SignalActionRequest,
        default_id: impl FnOnce() -> String,
        actor_source_ip: String,
        actor_token_id: &'static str,
    ) -> Result<Self, String> {
        let message = request.message.unwrap_or_default().trim().to_string();
        if matches!(request.action_type, SignalActionType::LogMarker) && message.is_empty() {
            return Err("action_type=log_marker requires a non-empty \"message\"".to_string());
        }
        let tables = validate_signal_tables(request.action_type, request.tables)?;
        let conditions =
            validate_signal_conditions(request.action_type, &tables, request.conditions)?;
        let signal_id = checked_signal_id("signal_id", request.signal_id.as_deref())?
            .unwrap_or_else(default_id);
        let correlation_id =
            checked_signal_id("correlation_id", request.correlation_id.as_deref())?
                .unwrap_or_else(|| signal_id.clone());
        Ok(Self {
            signal_id,
            correlation_id,
            action_type: request.action_type,
            message,
            traceparent: normalize_traceparent(request.traceparent.as_deref()),
            additional_data: request.additional_data.unwrap_or(serde_json::Value::Null),
            tables,
            conditions,
            actor_source_ip,
            actor_token_id,
        })
    }

    /// Identifies the signal: one id may be used for several actions.
    pub(super) fn key(&self) -> (String, String) {
        (
            self.signal_id.clone(),
            self.action_type.as_str().to_string(),
        )
    }
}

/// What became of a signal that was sent.
#[derive(Debug)]
pub(super) enum SignalOutcome {
    /// Started, or done already for an action that needs no waiting. `replay` when the id had
    /// been used before and nothing new was started.
    Accepted { state: String, replay: bool },
    /// Not started, and nothing was recorded: the same id can be sent again.
    Refused { error: &'static str },
}

/// Normalise and check the table list a signal carries.
///
/// `execute_snapshot` without tables has nothing to do, and accepting it would produce a
/// `COMPLETED` record for a no-op. Every other action carries no tables at all.
pub(super) fn validate_signal_tables(
    action_type: SignalActionType,
    tables: Option<Vec<String>>,
) -> Result<Vec<String>, String> {
    let tables: Vec<String> = tables
        .unwrap_or_default()
        .into_iter()
        .map(|table| table.trim().to_string())
        .filter(|table| !table.is_empty())
        .collect();

    match action_type {
        SignalActionType::ExecuteSnapshot if tables.is_empty() => Err(
            "action_type=execute_snapshot requires a non-empty \"tables\" list of \
             fully-qualified \"schema.table\" names"
                .to_string(),
        ),
        SignalActionType::ExecuteSnapshot => Ok(tables),
        _ if !tables.is_empty() => Err(format!(
            "\"tables\" is only meaningful for action_type=execute_snapshot, not {}",
            action_type.as_str()
        )),
        _ => Ok(Vec::new()),
    }
}

/// Normalise and check a request's per-table row filters against its table list.
///
/// A condition keyed to a table the request does not snapshot is silently inert — and
/// inert in the dangerous direction, because the backfill then reads the *whole* table
/// while the operator believes it is scoped. The mistake is almost always a typo in the
/// key, so it is rejected here rather than accepted and ignored.
///
/// A blank expression is rejected for the same reason: it reads as "filter this" and does
/// nothing.
pub(super) fn validate_signal_conditions(
    action_type: SignalActionType,
    tables: &[String],
    conditions: Option<BTreeMap<String, String>>,
) -> Result<BTreeMap<String, String>, String> {
    let conditions = conditions.unwrap_or_default();
    if conditions.is_empty() {
        return Ok(BTreeMap::new());
    }

    if !matches!(action_type, SignalActionType::ExecuteSnapshot) {
        return Err(format!(
            "\"conditions\" is only meaningful for action_type=execute_snapshot, not {}",
            action_type.as_str()
        ));
    }

    let mut normalized = BTreeMap::new();
    for (table, condition) in conditions {
        let table = table.trim().to_string();
        let condition = condition.trim().to_string();
        if condition.is_empty() {
            return Err(format!(
                "\"conditions\" entry for '{table}' is empty; omit the entry instead of \
                 sending a blank filter"
            ));
        }
        if !tables.contains(&table) {
            return Err(format!(
                "\"conditions\" names table '{table}', which is not in this request's \
                 \"tables\" list, so the filter would never be applied and the whole table \
                 would be backfilled. Check the spelling."
            ));
        }
        normalized.insert(table, condition);
    }
    Ok(normalized)
}

fn normalize_optional_id(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

/// Longest `signal_id`, `correlation_id` or `traceparent`. The ids go into every audit
/// entry and notification of the signal, which must stay within the audit detail budget.
const SIGNAL_ID_MAX_BYTES: usize = 256;

fn checked_signal_id(name: &str, value: Option<&str>) -> Result<Option<String>, String> {
    let id = normalize_optional_id(value);
    match &id {
        Some(id) if id.len() > SIGNAL_ID_MAX_BYTES || id.contains(char::is_control) => {
            Err(format!(
                "\"{name}\" must be at most {SIGNAL_ID_MAX_BYTES} bytes without control \
                 characters"
            ))
        }
        _ => Ok(id),
    }
}

/// A trace header never fails the request it decorates; an unusable one is dropped.
pub(super) fn normalize_traceparent(value: Option<&str>) -> Option<String> {
    normalize_optional_id(value)
        .filter(|value| value.len() <= SIGNAL_ID_MAX_BYTES && !value.contains(char::is_control))
}

/// Serialise a lifecycle record within the audit detail budget.
///
/// Notifications, replay detection and the signal metrics parse this text back, so it is
/// shortened field by field: cut as a string it would no longer be JSON.
pub(super) fn bounded_lifecycle_detail(mut detail: serde_json::Value) -> String {
    const ADDITIONAL_DATA_MAX_BYTES: usize = 1024;
    const SUFFIX: &str = " [truncated]";

    let text = detail.to_string();
    if text.len() <= AUDIT_DETAIL_MAX_BYTES {
        return text;
    }
    let additional = &detail["additional_data"];
    if additional.to_string().len() > ADDITIONAL_DATA_MAX_BYTES {
        let mut kept = serde_json::json!({ "truncated": true });
        if let Some(error) = additional["error"].as_str() {
            kept["error"] = crate::text::truncate_utf8(error, 256, SUFFIX).into();
        }
        detail["additional_data"] = kept;
    }
    let message = detail["message"].as_str().unwrap_or_default().to_string();
    let mut budget = message.len().min(AUDIT_DETAIL_MAX_BYTES);
    loop {
        let text = detail.to_string();
        if text.len() <= AUDIT_DETAIL_MAX_BYTES || budget == 0 {
            return text;
        }
        // Halved rather than computed: escaping makes the serialised length content-dependent.
        budget /= 2;
        detail["message"] = crate::text::truncate_utf8(&message, budget, SUFFIX).into();
    }
}

pub(super) fn is_control_lifecycle_state(state: &str) -> bool {
    matches!(
        state,
        "STARTED" | "IN_PROGRESS" | "PAUSED" | "RESUMED" | "COMPLETED" | "ABORTED" | "STOPPED"
    )
}

pub(super) fn is_control_action_type(action_type: &str) -> bool {
    matches!(
        action_type,
        "log_marker" | "execute_snapshot" | "pause_snapshot" | "resume_snapshot" | "stop_snapshot"
    )
}

pub(super) fn notification_from_audit_entry(
    entry: &AuditTrailEntry,
    run: Timestamp,
) -> Option<ControlNotification> {
    if !entry.action.starts_with("signal_") {
        return None;
    }

    let detail = serde_json::from_str::<serde_json::Value>(&entry.detail).ok()?;
    let signal_id = detail.get("signal_id")?.as_str()?.to_string();
    let correlation_id = detail
        .get("correlation_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(signal_id.as_str())
        .to_string();
    let action_type = detail
        .get("action_type")
        .and_then(serde_json::Value::as_str)?;
    if !is_control_action_type(action_type) {
        return None;
    }
    let state = detail
        .get("state")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("UNKNOWN")
        .to_string();
    if !is_control_lifecycle_state(&state) {
        return None;
    }
    let traceparent = detail
        .get("traceparent")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);

    Some(ControlNotification {
        id: entry.sequence,
        at: entry.at,
        signal_id,
        correlation_id,
        action_type: action_type.to_string(),
        state,
        traceparent,
        detail,
        run,
    })
}

pub(super) fn collect_control_notifications(data: &AdminStateData) -> Vec<ControlNotification> {
    data.audit_recent_entries
        .iter()
        .filter_map(|entry| notification_from_audit_entry(entry, data.started_at))
        .collect()
}

pub(super) fn notification_to_cloudevent(notification: &ControlNotification) -> serde_json::Value {
    notification_to_cloudevent_with_source(notification, "urn:cdc-server:admin:notifications")
}

pub(super) fn notification_to_cloudevent_with_source(
    notification: &ControlNotification,
    source: &str,
) -> serde_json::Value {
    let mut event = serde_json::Map::new();
    event.insert(
        "id".to_string(),
        serde_json::Value::String(notification.event_id()),
    );
    event.insert(
        "source".to_string(),
        serde_json::Value::String(source.to_string()),
    );
    event.insert(
        "type".to_string(),
        serde_json::Value::String(format!(
            "cdc.signal.{}",
            notification.state.to_ascii_lowercase()
        )),
    );
    event.insert(
        "specversion".to_string(),
        serde_json::Value::String("1.0".to_string()),
    );
    event.insert(
        "time".to_string(),
        serde_json::Value::String(crate::rfc3339::auto_si_offset(notification.at)),
    );
    event.insert(
        "datacontenttype".to_string(),
        serde_json::Value::String("application/json".to_string()),
    );
    event.insert(
        "signalid".to_string(),
        serde_json::Value::String(notification.signal_id.clone()),
    );
    event.insert(
        "correlationid".to_string(),
        serde_json::Value::String(notification.correlation_id.clone()),
    );
    event.insert(
        "actiontype".to_string(),
        serde_json::Value::String(notification.action_type.clone()),
    );
    if let Some(traceparent) = &notification.traceparent {
        event.insert(
            "traceparent".to_string(),
            serde_json::Value::String(traceparent.clone()),
        );
    }

    event.insert(
        "data".to_string(),
        serde_json::json!({
            "signal_id": notification.signal_id,
            "correlation_id": notification.correlation_id,
            "action_type": notification.action_type,
            "state": notification.state,
            "detail": notification.detail,
        }),
    );

    serde_json::Value::Object(event)
}

pub(super) fn is_terminal_state(state: &str) -> bool {
    matches!(
        state,
        "COMPLETED" | "ABORTED" | "PAUSED" | "RESUMED" | "STOPPED"
    )
}

pub(super) fn latest_signal_action_state(
    data: &AdminStateData,
    signal_id: &str,
    action_type: &str,
) -> Option<String> {
    data.audit_recent_entries.iter().rev().find_map(|entry| {
        if !entry.action.starts_with("signal_") {
            return None;
        }

        let Ok(detail) = serde_json::from_str::<serde_json::Value>(&entry.detail) else {
            return None;
        };

        let entry_signal_id = detail
            .get("signal_id")
            .and_then(serde_json::Value::as_str)?;
        let entry_action_type = detail
            .get("action_type")
            .and_then(serde_json::Value::as_str)?;
        let state = detail.get("state").and_then(serde_json::Value::as_str)?;

        if entry_signal_id == signal_id && entry_action_type == action_type {
            return Some(state.to_string());
        }

        None
    })
}

pub(super) async fn signal_action(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    // A `Result`, so that a caller without the token learns nothing about its body.
    request: Result<Json<SignalActionRequest>, JsonRejection>,
) -> Response {
    let Some(actor_token_id) = admin.auth_state.authorize(&headers, AdminScope::Write) else {
        return unauthorized_response();
    };
    let Json(mut request) = match request {
        Ok(request) => request,
        Err(rejection) => return rejection.into_response(),
    };
    if request.traceparent.is_none() {
        request.traceparent = headers
            .get("traceparent")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
    }
    let envelope = match SignalActionEnvelope::new(
        request,
        || format!("signal-{}", uuid::Uuid::new_v4()),
        peer_addr.ip().to_string(),
        actor_token_id,
    ) {
        Ok(envelope) => envelope,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };

    let mut body = serde_json::json!({
        "api_version": "v1",
        "signal_id": envelope.signal_id,
        "correlation_id": envelope.correlation_id,
        "action_type": envelope.action_type.as_str(),
    });
    let expected = envelope.action_type.terminal_state();
    match admin.execute_signal_action_envelope(envelope).await {
        SignalOutcome::Accepted { state, replay } => {
            body["current_state"] = state.into();
            body["expected_terminal_state"] = expected.into();
            body["idempotent_replay"] = replay.into();
            Json(body).into_response()
        }
        SignalOutcome::Refused { error } => {
            body["error"] = error.into();
            (
                StatusCode::SERVICE_UNAVAILABLE,
                [(RETRY_AFTER, "1")],
                Json(body),
            )
                .into_response()
        }
    }
}

pub(super) async fn notifications_authed(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Some(refusal) = admin
        .refuse_read(
            AbuseLimitScope::Status,
            "notifications",
            &headers,
            peer_addr,
        )
        .await
    {
        return refusal;
    }

    let data = admin.data.read().await;
    let notifications = collect_control_notifications(&data);
    Json(serde_json::json!({
        "api_version": "v1",
        "notifications_total": notifications.len(),
        "notifications": notifications,
    }))
    .into_response()
}

pub(super) async fn notifications_stream_authed(
    State(admin): State<AdminState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Some(refusal) = admin
        .refuse_read(
            AbuseLimitScope::Status,
            "notifications_stream",
            &headers,
            peer_addr,
        )
        .await
    {
        return refusal;
    }

    // Subscribe *before* reading the backlog. The other order has a hole: a notification
    // raised between the snapshot and the subscription belongs to neither, and the client
    // never sees it.
    let live = admin.notification_broadcast.subscribe();

    // `Last-Event-ID` is how EventSource resumes after a dropped connection — the browser
    // replays it automatically. Ignoring it, as the previous handler did, meant every
    // reconnect re-delivered the entire ring buffer.
    let (backlog, resume_after) = {
        let data = admin.data.read().await;
        let resume_after = headers
            .get("last-event-id")
            .and_then(|value| value.to_str().ok())
            .and_then(|id| resume_sequence(id, data.started_at));
        let backlog: Vec<ControlNotification> = collect_control_notifications(&data)
            .into_iter()
            .filter(|notification| resume_after.is_none_or(|after| notification.id > after))
            .collect();
        (backlog, resume_after)
    };

    let stream = futures::stream::unfold(
        (backlog.into_iter(), live, resume_after),
        |(mut backlog, mut live, mut last_id)| async move {
            if let Some(notification) = backlog.next() {
                last_id = Some(notification.id);
                let event = notification_sse_event(&notification);
                return Some((
                    Ok::<_, std::convert::Infallible>(event),
                    (backlog, live, last_id),
                ));
            }

            loop {
                match live.recv().await {
                    Ok(notification) => {
                        // The backlog and the live channel overlap by construction: a
                        // notification raised between the subscribe and the snapshot read
                        // appears in both. Suppressing anything not newer than the last id
                        // emitted is what makes the stream exactly-once for the client.
                        if last_id.is_some_and(|seen| notification.id <= seen) {
                            continue;
                        }
                        last_id = Some(notification.id);
                        let event = notification_sse_event(&notification);
                        return Some((Ok(event), (backlog, live, last_id)));
                    }
                    // Tell the client it has a gap rather than let it believe the sequence
                    // is complete. A silent gap in a control-plane feed is worse than a
                    // slow one.
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                        let event = axum::response::sse::Event::default()
                            .event("lagged")
                            .data(missed.to_string());
                        return Some((Ok(event), (backlog, live, last_id)));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                }
            }
        },
    );

    axum::response::sse::Sse::new(stream)
        .keep_alive(axum::response::sse::KeepAlive::new().interval(NOTIFICATION_STREAM_KEEPALIVE))
        .into_response()
}

/// Render one notification as an SSE event.
///
pub(super) fn notification_sse_event(
    notification: &ControlNotification,
) -> axum::response::sse::Event {
    axum::response::sse::Event::default()
        .id(notification.event_id())
        .event("notification")
        .json_data(notification_to_cloudevent(notification))
        .unwrap_or_else(|error| {
            axum::response::sse::Event::default()
                .event("error")
                .data(format!("failed to encode notification: {error}"))
        })
}
