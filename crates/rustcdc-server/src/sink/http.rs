use std::time::Duration;

use rustcdc::{
    SecretString,
    core::{Error as RtError, Event},
    sink::SinkAdapter,
};
use sha2::Digest;

use crate::config::{schema::HttpSinkConfig, validate_http_sink_url_policy};
use crate::sink::{
    HTTP_BATCH_RETRY_DURATION_MS_BUCKETS, HTTP_BATCH_SIZE_BUCKETS, HTTP_RETRY_DELAY_MS_BUCKETS,
};

#[derive(Debug, Clone, Default)]
pub struct DeliveryAccounting {
    pub accepted: u64,
    pub http_requests_total: u64,
    pub http_batch_size_samples_total: u64,
    pub http_batch_size_bucket_counts: [u64; HTTP_BATCH_SIZE_BUCKETS.len()],
    pub http_batch_oldest_event_age_ms_last: u64,
    pub http_pending_bytes_current: u64,
    pub http_pending_bytes_high_watermark: u64,
    pub http_retry_delay_samples_total: u64,
    pub http_retry_delay_bucket_counts: [u64; HTTP_RETRY_DELAY_MS_BUCKETS.len()],
    pub http_batch_retry_duration_samples_total: u64,
    pub http_batch_retry_duration_bucket_counts: [u64; HTTP_BATCH_RETRY_DURATION_MS_BUCKETS.len()],
    pub http_batch_retry_duration_ms_total: u64,
    pub http_batch_retry_duration_ms_last: u64,
    pub retried: u64,
    pub retryable_status_429: u64,
    pub retryable_status_5xx: u64,
    pub retryable_error_timeout: u64,
    pub retryable_error_other: u64,
    pub terminal: u64,
    pub terminal_status_4xx: u64,
    pub terminal_status_other: u64,
    pub terminal_error_timeout: u64,
    pub terminal_error_other: u64,
    pub dlq_written: u64,
}

pub struct HttpSink {
    client: reqwest::Client,
    url: String,
    timeout: Duration,
    batch_max_events: usize,
    batch_max_delay: Duration,
    max_pending_bytes: u64,
    max_retries: u32,
    backoff_initial: Duration,
    backoff_max: Duration,
    backoff_multiplier: f64,
    headers: Vec<(String, String)>,
    bearer_token: Option<SecretString>,
    /// Standard Webhooks signer, when `sink.http.signing` is configured.
    ///
    /// Built once: parsing a key per request would turn a configuration error into a
    /// per-request failure, and the keys do not change between them.
    signer: Option<crate::webhook::WebhookSigner>,
    /// Global time budget ceiling for retries within a single flush operation.
    /// Prevents unbounded retry storms during sustained failures.
    /// Default: configured via `sink.http.batch_retry_time_budget_ms`.
    batch_retry_time_budget: Duration,
    accounting: DeliveryAccounting,
    pending: Vec<Vec<u8>>,
    pending_bytes: u64,
    pending_since: Option<std::time::Instant>,
    /// Send every event as a request of its own until the batch ends: the receiver rejected
    /// a request holding several, and only a request of one says which event it rejects.
    isolate: bool,
    /// A batch has begun and not ended.
    in_batch: bool,
    closed: bool,
}

/// Why a request was given up.
#[derive(Debug)]
enum Failure {
    /// The receiver rejected what the request holds, not its sender or its address.
    Rejected(reqwest::StatusCode),
    Other(RtError),
}

/// Whether `status` is about the request's content: too large, or not processable. A 400 is
/// not: receivers answer it for a wrong path, header or signature as well, and quarantining
/// on it would drain the stream into the dead-letter queue.
fn rejects_content(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 413 | 422)
}

/// The delay `Retry-After` asks for: seconds, or a date.
fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let value = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let at = jiff::fmt::rfc2822::parse(value).ok()?.timestamp();
    Some(Duration::try_from(at.duration_since(jiff::Timestamp::now())).unwrap_or_default())
}

/// The certificates in `ca_cert_file`. A file without one is an error: every request would
/// fail with an untrusted issuer, and say nothing about the file.
fn private_ca(config: &HttpSinkConfig) -> rustcdc::core::Result<Vec<reqwest::Certificate>> {
    let Some(path) = &config.ca_cert_file else {
        return Ok(Vec::new());
    };
    let invalid = |why: String| {
        RtError::ConfigError(format!("sink.http.ca_cert_file '{}' {why}", path.display()))
    };
    let pem = std::fs::read(path).map_err(|e| invalid(format!("cannot be read: {e}")))?;
    let certificates = reqwest::Certificate::from_pem_bundle(&pem)
        .map_err(|e| invalid(format!("is not PEM: {e}")))?;
    if certificates.is_empty() {
        return Err(invalid("holds no certificate".to_string()));
    }
    Ok(certificates)
}

#[derive(Debug, Clone, Copy)]
enum DeliveryPhase {
    Retryable,
    Terminal,
}

impl HttpSink {
    pub fn new(config: &HttpSinkConfig) -> rustcdc::core::Result<Self> {
        validate_http_sink_url_policy(&config.url)
            .map_err(|e| RtError::ConfigError(e.to_string()))?;
        if !config.backoff_multiplier.is_finite() {
            return Err(RtError::ConfigError(
                "sink.http.backoff_multiplier must be finite".to_string(),
            ));
        }
        if config.max_pending_bytes == 0 {
            return Err(RtError::ConfigError(
                "sink.http.max_pending_bytes must be > 0".to_string(),
            ));
        }

        let is_https = config.url.starts_with("https://");
        let mut builder = reqwest::Client::builder()
            // Explicit TLS hardening — do not rely on library defaults.
            .min_tls_version(reqwest::tls::Version::TLS_1_2)
            // Allow http:// only for loopback (validated above by url_policy);
            // enforce https_only for all other endpoints as defence-in-depth.
            .https_only(is_https)
            // A followed 301, 302 or 303 turns the POST into a GET without its body, and the
            // target's 200 would read as delivery.
            .redirect(reqwest::redirect::Policy::none())
            // explicit connection-pool tuning.
            .pool_max_idle_per_host(config.pool_max_idle_per_host);

        for certificate in private_ca(config)? {
            builder = builder.add_root_certificate(certificate);
        }
        if let Some(secs) = config.tcp_keepalive_secs {
            builder = builder.tcp_keepalive(Duration::from_secs(secs));
        }
        if let Some(secs) = config.pool_idle_timeout_secs {
            builder = builder.pool_idle_timeout(Duration::from_secs(secs));
        }

        let client = builder
            .build()
            .map_err(|e| RtError::ConfigError(format!("failed to build HTTP client: {e}")))?;

        let headers = config
            .headers
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        Ok(Self {
            client,
            url: config.url.clone(),
            timeout: Duration::from_millis(config.timeout_ms),
            batch_max_events: config.batch_max_events,
            batch_max_delay: Duration::from_millis(config.batch_max_delay_ms),
            max_pending_bytes: config.max_pending_bytes,
            max_retries: config.max_retries,
            backoff_initial: Duration::from_millis(config.backoff_initial_ms),
            backoff_max: Duration::from_millis(config.backoff_max_ms),
            backoff_multiplier: config.backoff_multiplier,
            headers,
            bearer_token: config.bearer_token.clone(),
            signer: match &config.signing {
                Some(signing) => {
                    let signer = crate::webhook::WebhookSigner::new(
                        signing.scheme,
                        &signing.key,
                        &signing.previous_keys,
                    )
                    .map_err(RtError::ConfigError)?;
                    // The public key is logged because an operator needs it for the receiver and
                    // the configuration holds only the private seed. It is not a secret.
                    match signer.public_key() {
                        Some(public) => tracing::info!(
                            public_key = %public,
                            keys = signer.key_count(),
                            "http sink: signing requests with ed25519; give this public \
                             key to the receiver"
                        ),
                        None => tracing::info!(
                            keys = signer.key_count(),
                            "http sink: signing requests with HMAC-SHA256; the receiver \
                             verifies with the same shared secret, so prefer ed25519 \
                             where the receiver is not you"
                        ),
                    }
                    Some(signer)
                }
                None => None,
            },
            batch_retry_time_budget: Duration::from_millis(config.batch_retry_time_budget_ms),
            accounting: DeliveryAccounting::default(),
            pending: Vec::new(),
            pending_bytes: 0,
            pending_since: None,
            isolate: false,
            in_batch: false,
            closed: false,
        })
    }

    /// Validate HTTP endpoint connectivity before the pipeline starts by
    /// sending a HEAD request to the configured URL.  This ensures a
    /// misconfigured endpoint is caught early rather than on first event.
    pub async fn preflight_check(&self) -> Result<(), crate::error::AppError> {
        let result = self
            .client
            .head(&self.url)
            .timeout(Duration::from_secs(10))
            .send()
            .await;

        match result {
            Ok(resp) => {
                let status = resp.status();
                // 4xx responses that indicate the endpoint exists but rejects
                // HEAD or requires auth are acceptable signs of life.
                let is_sign_of_life = status.is_success()
                    || status == reqwest::StatusCode::UNAUTHORIZED       // 401: endpoint exists, auth needed
                    || status == reqwest::StatusCode::METHOD_NOT_ALLOWED // 405: HEAD not allowed but endpoint exists
                    || status == reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE // 415: content-type issue
                    || status.is_server_error(); // 5xx: server exists, but busy

                if is_sign_of_life {
                    tracing::info!(
                        url = %self.url,
                        status = %status,
                        "sink preflight: HTTP endpoint reachable"
                    );
                } else {
                    // Definitive 4xx (e.g. 404, 403, 410) strongly suggests a
                    // misconfigured URL.  Warn so operators notice at startup
                    // rather than discovering via DLQ writes.
                    tracing::warn!(
                        url = %self.url,
                        status = %status,
                        "sink preflight: HTTP endpoint answered with an unexpected status; \
                         check that the URL path is correct (pipeline will still start)"
                    );
                }
                Ok(())
            }
            Err(e) if e.is_connect() || e.is_timeout() => {
                Err(crate::error::AppError::Other(format!(
                    "sink preflight: HTTP endpoint '{}' unreachable: {e}",
                    self.url
                )))
            }
            Err(_) => {
                // Other reqwest errors (e.g., TLS handshake details) are
                // reachability indicators but not hard blockers — warn only.
                tracing::warn!(url = %self.url, "sink preflight: HTTP endpoint check inconclusive");
                Ok(())
            }
        }
    }

    /// The exponential backoff before retry `attempt`, spread by a fifth either way so
    /// pipelines that failed together do not return together.
    fn next_backoff(&self, attempt: u32) -> Duration {
        Duration::from_millis(crate::runtime::recovery::with_recoverable_error_jitter_ms(
            self.base_backoff(attempt).as_millis() as u64,
            0.2,
            crate::runtime::recovery::jitter_seed(),
        ))
    }

    fn base_backoff(&self, attempt: u32) -> Duration {
        let base_ms = self.backoff_initial.as_millis() as f64;
        let scaled = base_ms * self.backoff_multiplier.powi(attempt as i32);
        if !scaled.is_finite() {
            return self.backoff_max;
        }

        let capped = scaled
            .clamp(0.0, self.backoff_max.as_millis() as f64)
            .round();
        Duration::from_millis(capped as u64)
    }

    fn is_retryable_status(status: reqwest::StatusCode) -> bool {
        status.as_u16() == 429 || status.is_server_error()
    }

    fn classify_status(&mut self, status: reqwest::StatusCode, phase: DeliveryPhase) {
        match phase {
            DeliveryPhase::Retryable if status.as_u16() == 429 => {
                self.accounting.retryable_status_429 += 1;
            }
            DeliveryPhase::Retryable if status.is_server_error() => {
                self.accounting.retryable_status_5xx += 1;
            }
            DeliveryPhase::Terminal if status.is_client_error() => {
                self.accounting.terminal_status_4xx += 1;
            }
            DeliveryPhase::Terminal => {
                self.accounting.terminal_status_other += 1;
            }
            _ => {}
        }
    }

    fn classify_error(&mut self, error: &RtError, phase: DeliveryPhase) {
        let is_timeout = matches!(error, RtError::TimeoutError(_));
        match phase {
            DeliveryPhase::Retryable if is_timeout => {
                self.accounting.retryable_error_timeout += 1;
            }
            DeliveryPhase::Retryable => {
                self.accounting.retryable_error_other += 1;
            }
            DeliveryPhase::Terminal if is_timeout => {
                self.accounting.terminal_error_timeout += 1;
            }
            DeliveryPhase::Terminal => {
                self.accounting.terminal_error_other += 1;
            }
        }
    }

    fn observe_batch_size(&mut self, batch_events: usize) {
        self.accounting.http_batch_size_samples_total = self
            .accounting
            .http_batch_size_samples_total
            .saturating_add(1);
        let batch_events = batch_events as u64;
        for (index, upper_bound) in HTTP_BATCH_SIZE_BUCKETS.iter().enumerate() {
            if batch_events <= *upper_bound {
                self.accounting.http_batch_size_bucket_counts[index] =
                    self.accounting.http_batch_size_bucket_counts[index].saturating_add(1);
                return;
            }
        }

        let last = self.accounting.http_batch_size_bucket_counts.len() - 1;
        self.accounting.http_batch_size_bucket_counts[last] =
            self.accounting.http_batch_size_bucket_counts[last].saturating_add(1);
    }

    async fn send_once(&self, payload: bytes::Bytes) -> rustcdc::core::Result<reqwest::Response> {
        // Derived from the payload, so it is identical on every attempt at the same batch
        // — which is exactly what makes it usable as the receiver's deduplication key, and
        // what Standard Webhooks requires of `webhook-id`: "it remains the same no matter
        // how many times a webhook that has failed is retried".
        let idempotency_key = build_http_idempotency_key(&payload);
        let mut req = self
            .client
            .post(&self.url)
            .timeout(self.timeout)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            // Kept alongside `webhook-id`, carrying the same value. It predates the
            // signing support and is the spelling a receiver built against Stripe's
            // convention looks for; dropping it would break those for no gain.
            .header("Idempotency-Key", &idempotency_key)
            // `bytes::Bytes::clone` is a cheap reference-count bump — no heap copy.
            .body(payload.clone());

        if let Some(signer) = &self.signer {
            // Signed **per attempt**, not per batch. The timestamp is inside the signature
            // and receivers reject one outside their tolerance — five minutes, typically —
            // so a signature frozen at the first attempt would be rejected as a replay by
            // every retry after that, while this sink's retry budget runs to minutes. The
            // specification says the same: "every time an attempt is retried the timestamp
            // of the attempt is updated".
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or_default();
            // `payload` is the same `Bytes` handed to `body` above. Signing a different
            // buffer — a re-serialisation, a pretty-print — produces a signature the
            // receiver cannot reproduce, and nothing on this side would notice.
            let signature = signer.sign(&idempotency_key, timestamp, &payload);
            req = req
                .header(crate::webhook::HEADER_ID, &idempotency_key)
                .header(crate::webhook::HEADER_TIMESTAMP, timestamp.to_string())
                .header(crate::webhook::HEADER_SIGNATURE, signature);
        }

        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        if let Some(token) = &self.bearer_token {
            let token = token.resolve().map_err(|e| {
                RtError::ConfigError(format!("sink.http.bearer_token could not be resolved: {e}"))
            })?;
            req = req.bearer_auth(token);
        }

        req.send().await.map_err(|e| {
            if e.is_timeout() {
                RtError::TimeoutError(format!("HTTP sink timeout: {e}"))
            } else {
                RtError::SourceError(format!("HTTP sink request failed: {e}"))
            }
        })
    }

    async fn send_once_counted(
        &mut self,
        payload: bytes::Bytes,
    ) -> rustcdc::core::Result<reqwest::Response> {
        self.accounting.http_requests_total = self.accounting.http_requests_total.saturating_add(1);
        self.send_once(payload).await
    }

    async fn deliver_with_retry(
        &mut self,
        payload: bytes::Bytes,
        batch_start: std::time::Instant,
    ) -> Result<(), Failure> {
        let mut attempt = 0;
        loop {
            // `bytes::Bytes::clone` is a cheap reference-count bump — no heap copy per attempt.
            //
            // Every observation is classified, the give-up attempt included: it is the one an
            // operator needs, and with `max_retries = 0` the only one.
            let (error, wait) = match self.send_once_counted(payload.clone()).await {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(response) if Self::is_retryable_status(response.status()) => {
                    let status = response.status();
                    self.classify_status(status, DeliveryPhase::Retryable);
                    (
                        RtError::SourceError(format!("HTTP sink got {status}")),
                        retry_after(response.headers()),
                    )
                }
                Ok(response) => {
                    let status = response.status();
                    self.classify_status(status, DeliveryPhase::Terminal);
                    return Err(if rejects_content(status) {
                        Failure::Rejected(status)
                    } else {
                        Failure::Other(RtError::Unrecoverable(refusal(&response)))
                    });
                }
                Err(e) if e.is_recoverable() => {
                    self.classify_error(&e, DeliveryPhase::Retryable);
                    (e, None)
                }
                Err(e) => {
                    self.classify_error(&e, DeliveryPhase::Terminal);
                    return Err(Failure::Other(e));
                }
            };
            let wait = wait.unwrap_or_default().max(self.next_backoff(attempt));
            // A wait past the budget is left to the runtime, which holds the batch.
            if attempt >= self.max_retries
                || batch_start.elapsed() + wait > self.batch_retry_time_budget
            {
                return Err(Failure::Other(error));
            }
            attempt += 1;
            self.accounting.retried += 1;
            self.observe_retry_delay(wait);
            tokio::time::sleep(wait).await;
        }
    }

    fn observe_retry_delay(&mut self, delay: Duration) {
        self.accounting.http_retry_delay_samples_total = self
            .accounting
            .http_retry_delay_samples_total
            .saturating_add(1);

        let delay_ms = delay.as_millis() as u64;
        for (index, upper_bound) in HTTP_RETRY_DELAY_MS_BUCKETS.iter().enumerate() {
            if delay_ms <= *upper_bound {
                self.accounting.http_retry_delay_bucket_counts[index] =
                    self.accounting.http_retry_delay_bucket_counts[index].saturating_add(1);
                return;
            }
        }

        let last = self.accounting.http_retry_delay_bucket_counts.len() - 1;
        self.accounting.http_retry_delay_bucket_counts[last] =
            self.accounting.http_retry_delay_bucket_counts[last].saturating_add(1);
    }

    fn observe_batch_retry_duration(&mut self, duration: Duration) {
        let duration_ms = duration.as_millis() as u64;
        self.accounting.http_batch_retry_duration_samples_total = self
            .accounting
            .http_batch_retry_duration_samples_total
            .saturating_add(1);
        self.accounting.http_batch_retry_duration_ms_total = self
            .accounting
            .http_batch_retry_duration_ms_total
            .saturating_add(duration_ms);
        self.accounting.http_batch_retry_duration_ms_last = duration_ms;

        for (index, upper_bound) in HTTP_BATCH_RETRY_DURATION_MS_BUCKETS.iter().enumerate() {
            if duration_ms <= *upper_bound {
                self.accounting.http_batch_retry_duration_bucket_counts[index] =
                    self.accounting.http_batch_retry_duration_bucket_counts[index]
                        .saturating_add(1);
                return;
            }
        }

        let last = self
            .accounting
            .http_batch_retry_duration_bucket_counts
            .len()
            - 1;
        self.accounting.http_batch_retry_duration_bucket_counts[last] =
            self.accounting.http_batch_retry_duration_bucket_counts[last].saturating_add(1);
    }

    fn build_http_batch_payload(payloads: &[Vec<u8>]) -> Vec<u8> {
        if payloads.is_empty() {
            return b"[]".to_vec();
        }

        let payload_bytes = payloads.iter().map(Vec::len).sum::<usize>();
        let mut batch = Vec::with_capacity(payload_bytes + payloads.len() + 2);
        batch.push(b'[');

        for (idx, payload) in payloads.iter().enumerate() {
            if idx > 0 {
                batch.push(b',');
            }
            batch.extend_from_slice(payload);
        }

        batch.push(b']');
        batch
    }

    async fn send_batch_payload(&mut self, payloads: &[Vec<u8>]) -> rustcdc::core::Result<()> {
        self.observe_batch_size(payloads.len());
        let batch_start = std::time::Instant::now();
        // Convert to `bytes::Bytes` once — all retry attempts share the same allocation
        // via reference-count bumps rather than heap copies.
        let payload = bytes::Bytes::from(Self::build_http_batch_payload(payloads));
        let outcome = self.deliver_with_retry(payload, batch_start).await;
        self.observe_batch_retry_duration(batch_start.elapsed());
        let events = payloads.len() as u64;
        let failure = match outcome {
            Ok(()) => {
                self.accounting.accepted = self.accounting.accepted.saturating_add(events);
                return Ok(());
            }
            Err(failure) => failure,
        };
        self.accounting.terminal = self.accounting.terminal.saturating_add(events);
        Err(match failure {
            // During that event's own `send`, so the error is that event's.
            Failure::Rejected(status) if self.isolate => {
                RtError::ValidationError(vec![format!("the HTTP receiver answered {status}")])
            }
            Failure::Rejected(status) => {
                self.isolate = true;
                RtError::SourceError(format!(
                    "the HTTP receiver answered {status} to {events} event(s); sending the batch \
                     again one event per request to find which it rejects"
                ))
            }
            Failure::Other(error) => error,
        })
    }

    async fn flush_pending(&mut self) -> rustcdc::core::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }

        let oldest_event_age_ms = self
            .pending_since
            .map(|started| started.elapsed().as_millis() as u64)
            .unwrap_or(0);
        self.accounting.http_batch_oldest_event_age_ms_last = oldest_event_age_ms;

        let payloads = std::mem::take(&mut self.pending);
        self.discard_pending();
        self.send_batch_payload(&payloads).await
    }

    fn discard_pending(&mut self) {
        self.pending.clear();
        self.pending_bytes = 0;
        self.accounting.http_pending_bytes_current = 0;
        self.pending_since = None;
    }

    fn should_flush_pending_by_delay(&self) -> bool {
        self.pending_since
            .is_some_and(|started| started.elapsed() >= self.batch_max_delay)
    }

    async fn enqueue_and_maybe_flush(&mut self, payload: Vec<u8>) -> rustcdc::core::Result<()> {
        let payload_len = payload.len() as u64;
        if payload_len > self.max_pending_bytes {
            return Err(RtError::ValidationError(vec![format!(
                "HTTP sink event payload {} bytes exceeds sink.http.max_pending_bytes {}",
                payload_len, self.max_pending_bytes
            )]));
        }

        if self.pending_bytes.saturating_add(payload_len) > self.max_pending_bytes {
            self.flush_pending().await?;
        }

        if self.pending.is_empty() {
            self.pending_since = Some(std::time::Instant::now());
        }

        self.pending_bytes = self.pending_bytes.saturating_add(payload_len);
        self.accounting.http_pending_bytes_current = self.pending_bytes;
        if self.pending_bytes > self.accounting.http_pending_bytes_high_watermark {
            self.accounting.http_pending_bytes_high_watermark = self.pending_bytes;
        }
        self.pending.push(payload);

        if self.isolate
            || self.pending.len() >= self.batch_max_events
            || self.should_flush_pending_by_delay()
        {
            self.flush_pending().await?;
        }

        Ok(())
    }

    async fn send_internal(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        let payload =
            serde_json::to_vec(event).map_err(|e| RtError::SerializationError(e.to_string()))?;
        self.enqueue_and_maybe_flush(payload).await
    }

    pub async fn send_json_bytes(&mut self, event_json: &[u8]) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }
        self.enqueue_and_maybe_flush(event_json.to_vec()).await
    }

    pub async fn send_json_vec(&mut self, event_json: Vec<u8>) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }
        self.enqueue_and_maybe_flush(event_json).await
    }

    #[cfg(test)]
    pub fn accounting(&self) -> &DeliveryAccounting {
        &self.accounting
    }

    pub fn delivery_metrics(&self) -> DeliveryAccounting {
        self.accounting.clone()
    }

    pub fn pending_events(&self) -> usize {
        self.pending.len()
    }

    pub fn pending_bytes(&self) -> u64 {
        self.pending_bytes
    }

    pub fn flush_tick_interval(&self) -> std::time::Duration {
        self.batch_max_delay
    }
}

/// What a status no retry changes says about the configuration.
fn refusal(response: &reqwest::Response) -> String {
    let status = response.status();
    if status.is_redirection() {
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("<no Location>");
        return format!(
            "the HTTP endpoint answered {status} with a redirect to '{location}', which is not \
             followed; set sink.http.url to the final address"
        );
    }
    format!(
        "the HTTP endpoint refused the request with {status}; check sink.http.url, its \
         credentials and headers. A receiver that rejects an event for its content answers 422"
    )
}

fn build_http_idempotency_key(payload: &[u8]) -> String {
    let digest = sha2::Sha256::digest(payload);
    format!("cdc-http-{}", hex::encode(digest))
}

impl SinkAdapter for HttpSink {
    fn name(&self) -> &str {
        "http"
    }

    async fn send(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        self.send_internal(event).await
    }

    async fn flush(&mut self) -> rustcdc::core::Result<()> {
        self.flush_pending().await
    }

    async fn close(&mut self) -> rustcdc::core::Result<()> {
        if !self.closed {
            self.flush_pending().await?;
            self.closed = true;
        }

        let accounting = self.accounting.clone();
        tracing::info!(
            accepted = accounting.accepted,
            retried = accounting.retried,
            terminal = accounting.terminal,
            "http sink delivery accounting"
        );
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    async fn begin_batch(&mut self) -> rustcdc::core::Result<()> {
        if std::mem::replace(&mut self.in_batch, true) {
            // The same events come again; what is still buffered would go out twice.
            self.discard_pending();
        }
        Ok(())
    }

    fn end_batch(&mut self) {
        self.in_batch = false;
        self.isolate = false;
    }

    fn flush_tick_interval(&self) -> Option<std::time::Duration> {
        Some(self.batch_max_delay)
    }

    fn delivery_guarantee(&self) -> rustcdc::sink::SinkDeliveryGuarantee {
        // HTTP sink delivers at-least-once: retries are attempted on transient
        // failures, but duplicate delivery is possible.
        rustcdc::sink::SinkDeliveryGuarantee::AtLeastOnce
    }

    fn queue_depth(&self) -> Option<usize> {
        Some(self.pending_events())
    }

    async fn preflight_check(&mut self) -> rustcdc::core::Result<()> {
        // Reborrow as `&Self` so method resolution picks the inherent
        // `preflight_check(&self)` instead of this trait method (which would
        // cause infinite recursion since both have the same name).
        let this: &Self = self;
        this.preflight_check()
            .await
            .map_err(rustcdc::core::Error::from)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use rustcdc::SecretString;
    use rustcdc::core::{Event, Operation, SourceMetadata};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::HttpSink;
    use crate::config::schema::HttpSinkConfig;
    use rustcdc::sink::SinkAdapter;

    fn extract_header(req: &str, header_name: &str) -> Option<String> {
        req.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case(header_name) {
                Some(value.trim().to_string())
            } else {
                None
            }
        })
    }

    fn sample_event() -> Event {
        Event::builder("users", Operation::Insert)
            .after(json!({"id": 1, "name": "alice"}))
            .source(SourceMetadata::new("postgres", "0/16B6A70", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build()
    }

    async fn spawn_http_server(
        statuses: Arc<Mutex<Vec<u16>>>,
        captures: Arc<Mutex<Vec<String>>>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };

                let mut buf = vec![0u8; 16 * 1024];
                let Ok(n) = socket.read(&mut buf).await else {
                    continue;
                };
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                captures.lock().expect("captures lock").push(req);

                let status = {
                    let mut s = statuses.lock().expect("statuses lock");
                    if s.is_empty() { 200 } else { s.remove(0) }
                };
                let response = format!(
                    "HTTP/1.1 {status} TEST\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });

        format!("http://{addr}")
    }

    /// Answers each request with the next of `responses` (raw head lines after the version),
    /// then `200 OK`, and records what it was sent.
    async fn respond(responses: Vec<&'static str>) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        tokio::spawn(async move {
            let mut responses = responses.into_iter();
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 64 * 1024];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                seen.lock()
                    .expect("requests")
                    .push(String::from_utf8_lossy(&buf[..n]).to_string());
                let head = responses.next().unwrap_or("200 OK");
                let _ = socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {head}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await;
            }
        });
        (format!("http://{addr}/events"), requests)
    }

    fn config(url: &str, overrides: serde_json::Value) -> HttpSinkConfig {
        let mut config = json!({
            "url": url,
            "batch_max_delay_ms": 60_000,
            "backoff_initial_ms": 1,
            "backoff_max_ms": 1,
            "max_retries": 0,
        });
        config
            .as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        serde_json::from_value(config).expect("http config")
    }

    fn numbered(id: u64) -> Event {
        Event::builder("users", Operation::Insert)
            .after(json!({"id": id}))
            .source(SourceMetadata::new("postgres", format!("0/{id}"), id))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build()
    }

    /// The batch loop's path: a router over this sink, an optional dead-letter file, and
    /// the retry the run loop makes for every recoverable error.
    async fn run(
        cfg: &HttpSinkConfig,
        events: Vec<Event>,
        dlq: Option<&std::path::Path>,
    ) -> (Result<(), crate::error::AppError>, u32) {
        let binding = crate::sink::build_binding(
            &crate::config::schema::SinkConfig::Http(cfg.clone()),
            &crate::sink::SinkBuildContext::new(1 << 20),
        )
        .await
        .expect("binding");
        let mut router = crate::pipeline::router::single(binding);
        let dlq = match dlq {
            Some(path) => crate::dlq::DeadLetterQueue::build(
                &serde_json::from_value(json!({
                    "enabled": true, "type": "file", "path": path
                }))
                .expect("dlq config"),
            )
            .await
            .expect("dlq")
            .map(tokio::sync::Mutex::new),
            None => None,
        };
        let transforms = crate::pipeline::transform::TransformPipeline::from_config(
            Default::default(),
            Vec::new(),
        )
        .expect("pipeline");
        let mut retries = 0;
        loop {
            let result = crate::runtime::batch::process_batch_events(
                &mut router,
                events.clone(),
                &transforms,
                1,
                100,
                16,
                5_000,
                5_000,
                dlq.as_ref(),
            )
            .await;
            match result {
                Err(error) if error.is_recoverable() && retries < 5 => retries += 1,
                other => return (other.map(|_| ()), retries),
            }
        }
    }

    /// Following a redirect turns the POST into a GET without a body, and the target's 200
    /// would read as delivery.
    #[tokio::test]
    async fn a_redirect_is_refused_not_followed() {
        for status in ["301 Moved", "302 Found", "307 Temporary", "308 Permanent"] {
            let head: &'static str = format!("{status}\r\nLocation: /login").leak();
            let (url, requests) = respond(vec![head]).await;
            let (result, _) = run(&config(&url, json!({})), vec![numbered(1)], None).await;
            let error = result.expect_err(status).to_string();
            assert!(error.contains("redirect"), "{status}: {error}");
            assert_eq!(requests.lock().unwrap().len(), 1, "{status}");
        }
    }

    /// The receiver refuses one event of three for what it holds. That event is recorded,
    /// the others are delivered, and every body is the array a receiver parses.
    #[tokio::test]
    async fn an_event_the_receiver_rejects_is_dead_lettered_and_the_rest_delivered() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dlq = dir.path().join("dlq.jsonl");
        let (url, requests) =
            respond(vec!["422 Unprocessable", "200 OK", "422 Unprocessable"]).await;
        let (result, _) = run(
            &config(&url, json!({})),
            vec![numbered(1), numbered(2), numbered(3)],
            Some(&dlq),
        )
        .await;
        result.expect("the batch goes through");

        let records = std::fs::read_to_string(&dlq).expect("dlq file");
        assert_eq!(records.lines().count(), 1, "{records}");
        assert!(records.contains("\"0/2\""), "{records}");
        let requests = requests.lock().unwrap();
        let bodies: Vec<serde_json::Value> = requests
            .iter()
            .map(|req| serde_json::from_str(request_body(req)).expect("json body"))
            .collect();
        assert!(bodies.iter().all(|body| body.is_array()), "{bodies:?}");
        assert_eq!(bodies.len(), 4, "the batch, then each event alone");
    }

    /// Without a dead-letter queue a rejected event stops the pipeline, after the one retry
    /// that names it.
    #[tokio::test]
    async fn a_rejected_event_without_a_dead_letter_queue_halts() {
        let (url, requests) = respond(vec!["422 Unprocessable"; 50]).await;
        let (result, retries) = run(&config(&url, json!({})), vec![numbered(1)], None).await;
        let error = result.expect_err("halts");
        assert!(error.is_dead_letterable(), "{error}");
        assert_eq!((retries, requests.lock().unwrap().len()), (1, 2));
    }

    /// A refused credential or a wrong path is not the event's fault: with a dead-letter
    /// queue configured, quarantining would drain the stream into it.
    #[tokio::test]
    async fn an_endpoint_that_refuses_the_sender_halts_and_dead_letters_nothing() {
        for status in ["401 Unauthorized", "403 Forbidden", "404 Not Found"] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dlq = dir.path().join("dlq.jsonl");
            let (url, requests) = respond(vec![status; 50]).await;
            let (result, retries) = run(
                &config(&url, json!({})),
                vec![numbered(1), numbered(2)],
                Some(&dlq),
            )
            .await;
            let error = result.expect_err(status);
            assert!(!error.is_recoverable(), "{status}: {error}");
            assert!(!dlq.exists(), "{status}");
            assert_eq!(
                (retries, requests.lock().unwrap().len()),
                (0, 1),
                "{status}"
            );
        }
    }

    /// `Retry-After` says when the receiver will take the next request.
    #[tokio::test]
    async fn retry_after_is_honoured() {
        let (url, _) = respond(vec!["429 Too Many\r\nRetry-After: 1"]).await;
        let started = std::time::Instant::now();
        let (result, _) = run(
            &config(&url, json!({ "max_retries": 1 })),
            vec![numbered(1)],
            None,
        )
        .await;
        result.expect("delivered on the retry");
        assert!(started.elapsed() >= Duration::from_secs(1));
    }

    #[tokio::test]
    async fn retries_and_succeeds() {
        let statuses = Arc::new(Mutex::new(vec![500, 502, 200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let cfg = HttpSinkConfig {
            url,
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 10,
            max_pending_bytes: 1024 * 1024,
            max_retries: 3,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 5,
            backoff_multiplier: 2.0,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event())
            .await
            .expect("delivery should succeed");
        sink.flush().await.expect("flush should succeed");
        assert_eq!(sink.accounting().accepted, 1);
        assert_eq!(sink.accounting().http_batch_size_samples_total, 1);
        assert_eq!(sink.accounting().http_requests_total, 3);
        assert_eq!(sink.accounting().retried, 2);
        assert_eq!(sink.accounting().http_retry_delay_samples_total, 2);
        assert_eq!(sink.accounting().http_batch_retry_duration_samples_total, 1);
        assert!(sink.accounting().http_batch_retry_duration_ms_total > 0);
        assert!(
            sink.accounting().http_batch_retry_duration_ms_last
                <= sink.accounting().http_batch_retry_duration_ms_total
        );
        assert_eq!(sink.accounting().retryable_status_429, 0);
        assert_eq!(sink.accounting().retryable_status_5xx, 2);
        assert_eq!(sink.accounting().retryable_error_timeout, 0);
        assert_eq!(sink.accounting().retryable_error_other, 0);
        assert_eq!(sink.accounting().terminal, 0);
        assert_eq!(sink.accounting().terminal_status_4xx, 0);
        assert_eq!(sink.accounting().terminal_status_other, 0);
        assert_eq!(sink.accounting().terminal_error_timeout, 0);
        assert_eq!(sink.accounting().terminal_error_other, 0);
        let requests = captures.lock().expect("captures lock");
        assert_eq!(requests.len(), 3);
        let first_key = extract_header(&requests[0], "idempotency-key")
            .expect("first request should include Idempotency-Key");
        for req in requests.iter().skip(1) {
            let key = extract_header(req, "idempotency-key")
                .expect("retry request should include Idempotency-Key");
            assert_eq!(
                key, first_key,
                "retries must reuse the same idempotency key"
            );
        }
    }

    // ── Standard Webhooks signing ────────────────────────────────────────────

    fn signed_cfg(url: String, scheme: crate::webhook::WebhookSignatureScheme) -> HttpSinkConfig {
        let key = match scheme {
            crate::webhook::WebhookSignatureScheme::HmacSha256 => {
                "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw".to_string()
            }
            crate::webhook::WebhookSignatureScheme::Ed25519 => {
                use base64::Engine as _;
                format!(
                    "whsk_{}",
                    base64::engine::general_purpose::STANDARD.encode([9u8; 32])
                )
            }
        };
        HttpSinkConfig {
            url,
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 10,
            max_pending_bytes: 1024 * 1024,
            max_retries: 3,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 5,
            backoff_multiplier: 2.0,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: Some(crate::config::sink::HttpSigningConfig {
                scheme,
                key: rustcdc::SecretString::from(key),
                previous_keys: Vec::new(),
            }),
        }
    }

    /// The body of a captured raw HTTP request — everything after the blank line.
    fn request_body(req: &str) -> &str {
        req.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
    }

    /// End-to-end: the three headers are present, and the signature is one a receiver can
    /// actually verify — recomputed here from the captured id, timestamp and body rather
    /// than compared against a value this code also produced.
    #[tokio::test]
    async fn a_signed_request_carries_a_signature_the_receiver_can_verify() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let cfg = signed_cfg(url, crate::webhook::WebhookSignatureScheme::HmacSha256);
        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event()).await.expect("send");
        sink.flush().await.expect("flush");

        let requests = captures.lock().expect("captures lock");
        assert_eq!(requests.len(), 1);
        let req = &requests[0];

        let id = extract_header(req, "webhook-id").expect("webhook-id");
        let timestamp = extract_header(req, "webhook-timestamp").expect("webhook-timestamp");
        let signature = extract_header(req, "webhook-signature").expect("webhook-signature");

        // The receiver's idempotency key and the long-standing `Idempotency-Key` must
        // agree — they are one value, and two spellings that could drift would be worse
        // than one.
        assert_eq!(
            Some(id.clone()),
            extract_header(req, "idempotency-key"),
            "webhook-id and Idempotency-Key must carry the same value"
        );

        // Verify exactly as a receiver would: re-sign `{id}.{timestamp}.{body}`.
        let signer = crate::webhook::WebhookSigner::new(
            crate::webhook::WebhookSignatureScheme::HmacSha256,
            &rustcdc::SecretString::from("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw".to_string()),
            &[],
        )
        .expect("signer");
        let expected = signer.sign(
            &id,
            timestamp.parse::<i64>().expect("timestamp is an integer"),
            request_body(req).as_bytes(),
        );
        assert_eq!(
            signature, expected,
            "the signature must cover the id, the timestamp and the body as sent"
        );
        assert!(signature.starts_with("v1,"), "{signature}");
    }

    /// The half of the contract that is easiest to get backwards: the id is stable so the
    /// receiver can deduplicate, and the timestamp — and therefore the signature — is
    /// fresh so a late retry is not rejected as a replay.
    #[tokio::test]
    async fn a_retry_reuses_the_id_and_re_signs_with_a_fresh_timestamp() {
        let statuses = Arc::new(Mutex::new(vec![500, 200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let mut cfg = signed_cfg(url, crate::webhook::WebhookSignatureScheme::HmacSha256);
        // Long enough that the two attempts land in different seconds, so the timestamp
        // genuinely differs rather than passing by accident.
        cfg.backoff_initial_ms = 1_100;
        cfg.backoff_max_ms = 1_100;

        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event()).await.expect("send");
        sink.flush().await.expect("flush");

        let requests = captures.lock().expect("captures lock");
        assert_eq!(requests.len(), 2, "one failure, one retry");

        let first_id = extract_header(&requests[0], "webhook-id").expect("id");
        let second_id = extract_header(&requests[1], "webhook-id").expect("id");
        assert_eq!(
            first_id, second_id,
            "a retried batch must keep its id, or the receiver cannot deduplicate it"
        );

        let first_ts = extract_header(&requests[0], "webhook-timestamp").expect("ts");
        let second_ts = extract_header(&requests[1], "webhook-timestamp").expect("ts");
        assert_ne!(
            first_ts, second_ts,
            "the timestamp must be regenerated per attempt, or a retry outside the \
             receiver's tolerance is rejected as a replay"
        );

        let first_sig = extract_header(&requests[0], "webhook-signature").expect("sig");
        let second_sig = extract_header(&requests[1], "webhook-signature").expect("sig");
        assert_ne!(
            first_sig, second_sig,
            "a fresh timestamp must produce a fresh signature, or the timestamp is not \
             actually covered"
        );
    }

    #[tokio::test]
    async fn an_ed25519_signed_request_uses_the_v1a_tag() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let cfg = signed_cfg(url, crate::webhook::WebhookSignatureScheme::Ed25519);
        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event()).await.expect("send");
        sink.flush().await.expect("flush");

        let requests = captures.lock().expect("captures lock");
        let signature = extract_header(&requests[0], "webhook-signature").expect("signature");
        assert!(signature.starts_with("v1a,"), "{signature}");
    }

    /// Unsigned is still the default, and must stay clean: a receiver that sees
    /// `webhook-signature` will try to verify it.
    #[tokio::test]
    async fn an_unsigned_sink_sends_no_webhook_headers() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let mut cfg = signed_cfg(url, crate::webhook::WebhookSignatureScheme::HmacSha256);
        cfg.signing = None;

        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event()).await.expect("send");
        sink.flush().await.expect("flush");

        let requests = captures.lock().expect("captures lock");
        for header in ["webhook-id", "webhook-timestamp", "webhook-signature"] {
            assert!(
                extract_header(&requests[0], header).is_none(),
                "{header} must be absent when signing is not configured"
            );
        }
        assert!(
            extract_header(&requests[0], "idempotency-key").is_some(),
            "the idempotency key predates signing and is unconditional"
        );
    }

    #[tokio::test]
    async fn batches_multiple_events_into_single_request() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let cfg = HttpSinkConfig {
            url,
            timeout_ms: 1000,
            batch_max_events: 2,
            batch_max_delay_ms: 60_000,
            max_pending_bytes: 1024 * 1024,
            max_retries: 1,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 5,
            backoff_multiplier: 2.0,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event())
            .await
            .expect("first event should enqueue");
        assert_eq!(captures.lock().expect("captures lock").len(), 0);

        sink.send(&sample_event())
            .await
            .expect("second event should trigger batch flush");

        tokio::time::sleep(Duration::from_millis(20)).await;
        let requests = captures.lock().expect("captures lock");
        assert_eq!(requests.len(), 1);
        assert!(
            extract_header(&requests[0], "idempotency-key").is_some(),
            "batch request should include Idempotency-Key"
        );
        assert!(requests[0].contains("[{"));
        assert_eq!(sink.accounting().accepted, 2);
        assert_eq!(sink.accounting().http_batch_size_samples_total, 1);
        assert_eq!(sink.accounting().http_requests_total, 1);
    }

    #[tokio::test]
    async fn records_oldest_event_age_and_pending_event_count_on_flush() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let cfg = HttpSinkConfig {
            url,
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 60_000,
            max_pending_bytes: 1024 * 1024,
            max_retries: 0,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 5,
            backoff_multiplier: 2.0,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event())
            .await
            .expect("event should enqueue");
        assert_eq!(
            sink.pending_events(),
            1,
            "event should be pending before flush"
        );

        tokio::time::sleep(Duration::from_millis(15)).await;
        sink.flush().await.expect("flush should succeed");

        assert_eq!(
            sink.pending_events(),
            0,
            "pending events should clear after flush"
        );
        assert_eq!(captures.lock().expect("captures lock").len(), 1);
        assert!(
            sink.accounting().http_batch_oldest_event_age_ms_last >= 10,
            "expected oldest pending age to be recorded on flush"
        );
        assert!(
            sink.accounting().http_batch_oldest_event_age_ms_last < 5_000,
            "milliseconds, not microseconds"
        );
        assert_eq!(sink.accounting().http_pending_bytes_current, 0);
        assert!(
            sink.accounting().http_pending_bytes_high_watermark > 0,
            "expected pending byte high-watermark to be recorded"
        );
    }

    #[tokio::test]
    async fn rejects_event_larger_than_max_pending_bytes() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures).await;

        let cfg = HttpSinkConfig {
            url,
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 60_000,
            max_pending_bytes: 1,
            max_retries: 0,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 5,
            backoff_multiplier: 2.0,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let mut sink = HttpSink::new(&cfg).expect("sink");
        let err = sink
            .send(&sample_event())
            .await
            .expect_err("event should fail when larger than max_pending_bytes");
        assert!(
            err.to_string().contains("max_pending_bytes"),
            "unexpected error: {err}"
        );
        assert_eq!(sink.accounting().http_pending_bytes_current, 0);
        assert_eq!(sink.accounting().http_pending_bytes_high_watermark, 0);
    }

    #[tokio::test]
    async fn sends_authorization_and_custom_headers() {
        let statuses = Arc::new(Mutex::new(vec![200]));
        let captures = Arc::new(Mutex::new(Vec::new()));
        let url = spawn_http_server(statuses, captures.clone()).await;

        let mut headers = std::collections::HashMap::new();
        headers.insert("x-cdc-source".to_string(), "unit-test".to_string());
        let cfg = HttpSinkConfig {
            url,
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 10,
            max_pending_bytes: 1024 * 1024,
            max_retries: 0,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 1,
            backoff_multiplier: 2.0,
            headers,
            bearer_token: Some(SecretString::from_callback("http-test-token", || {
                Ok("top-secret-token".to_string())
            })),
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let mut sink = HttpSink::new(&cfg).expect("sink");
        sink.send(&sample_event())
            .await
            .expect("delivery should succeed");
        sink.flush().await.expect("flush should succeed");

        let requests = captures.lock().expect("captures lock");
        assert_eq!(requests.len(), 1);
        let req = requests[0].to_ascii_lowercase();
        assert!(req.contains("authorization: bearer top-secret-token"));
        assert!(req.contains("x-cdc-source: unit-test"));
    }

    #[test]
    fn rejects_non_loopback_http_endpoint_even_when_tls_is_enabled() {
        let cfg = HttpSinkConfig {
            url: "http://example.com/events".to_string(),
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 10,
            max_pending_bytes: 1024 * 1024,
            max_retries: 0,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 1,
            backoff_multiplier: 2.0,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let err = match HttpSink::new(&cfg) {
            Ok(_) => panic!("non-loopback http endpoint must be rejected"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("must use https"));
    }

    #[test]
    fn preserves_fractional_backoff_growth() {
        let cfg = HttpSinkConfig {
            url: "https://example.com/events".to_string(),
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 10,
            max_pending_bytes: 1024 * 1024,
            max_retries: 0,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 10,
            backoff_multiplier: 1.5,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let sink = HttpSink::new(&cfg).expect("sink");
        assert_eq!(sink.base_backoff(1), Duration::from_millis(2));
    }

    #[test]
    fn rejects_non_finite_backoff_multiplier() {
        let cfg = HttpSinkConfig {
            url: "https://example.com/events".to_string(),
            timeout_ms: 1000,
            batch_max_events: 64,
            batch_max_delay_ms: 10,
            max_pending_bytes: 1024 * 1024,
            max_retries: 0,
            batch_retry_time_budget_ms: 30_000,
            backoff_initial_ms: 1,
            backoff_max_ms: 1,
            backoff_multiplier: f64::NAN,
            headers: std::collections::HashMap::new(),
            bearer_token: None,
            ca_cert_file: None,
            pool_max_idle_per_host: 10,
            pool_idle_timeout_secs: None,
            tcp_keepalive_secs: None,
            codec: None,
            signing: None,
        };

        let err = match HttpSink::new(&cfg) {
            Ok(_) => panic!("non-finite backoff multiplier must be rejected"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("must be finite"));
    }
}
