//! Error types used across the crate.

/// Shared result type for rustcdc.
pub type Result<T> = std::result::Result<T, Error>;

/// Classifies the root cause of a [`Error::SourceError`].
///
/// Use this to drive retry policy, alerting, and circuit-breaker decisions
/// without parsing free-form error strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SourceErrorKind {
    /// Transient network interruption (TCP reset, timeout, short disconnect).
    NetworkTransient,
    /// Authentication or authorisation failure (wrong credentials, privilege revoked).
    AuthFailed,
    /// Source schema changed in an incompatible way.
    SchemaMismatch,
    /// Replication slot or equivalent source-side tracking object not found.
    SlotNotFound,
    /// The replication slot exists but the source invalidated it, discarding the log it
    /// was retaining — PostgreSQL's `max_slot_wal_keep_size` or `idle_replication_slot_timeout`.
    ///
    /// The changes between the last confirmed position and the invalidation are gone from
    /// the source. Neither a retry nor a restart can bring them back; recovering means a new
    /// slot and a re-snapshot, which an operator has to choose.
    SlotInvalidated,
    /// Source quota exceeded (e.g. max connections, WAL limits).
    QuotaExceeded,
    /// Error could not be classified into one of the above categories.
    Unknown,
}

impl SourceErrorKind {
    /// Returns `true` if this kind represents a condition that may resolve on retry.
    ///
    /// `Unknown` is treated as recoverable, matching the classification of an
    /// unclassified [`Error::SourceError`]: the overwhelmingly common source failure
    /// is a transient network condition, and treating an unclassified one as terminal
    /// would shut a pipeline down on a blip. Classify explicitly to get the stricter
    /// behaviour — `AuthFailed`, `SchemaMismatch`, `SlotNotFound` and `SlotInvalidated`
    /// all need an operator, and retrying them just delays the page.
    pub fn is_recoverable(self) -> bool {
        matches!(
            self,
            Self::NetworkTransient | Self::QuotaExceeded | Self::Unknown
        )
    }

    /// Stable lowercase identifier, for metric labels and structured log fields.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NetworkTransient => "network_transient",
            Self::AuthFailed => "auth_failed",
            Self::SchemaMismatch => "schema_mismatch",
            Self::SlotNotFound => "slot_not_found",
            Self::SlotInvalidated => "slot_invalidated",
            Self::QuotaExceeded => "quota_exceeded",
            Self::Unknown => "unknown",
        }
    }
}

/// Coarse error category for policy decisions.
///
/// Returned by [`Error::kind`]. Callers should match on this enum rather than
/// on the raw [`Error`] variant to write policy logic that is robust to new
/// error variants being added in minor releases.
///
/// # Example
///
/// ```rust
/// use rustcdc::core::{Error, ErrorKind};
///
/// let err = Error::SourceError("connection reset".into());
/// match err.kind() {
///     ErrorKind::Transient => println!("retry with backoff"),
///     ErrorKind::Terminal => println!("escalate to operator"),
///     ErrorKind::Configuration => println!("fix config and restart"),
///     _ => println!("unknown kind — treat as terminal"),
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Transient source or network condition — safe to retry with backoff.
    ///
    /// Covers [`Error::SourceError`] and [`Error::TimeoutError`].
    Transient,
    /// Permanent failure that retrying will not resolve.
    ///
    /// Covers [`Error::Unrecoverable`], [`Error::CheckpointError`],
    /// [`Error::SchemaError`], [`Error::StateError`], [`Error::TransformError`],
    /// [`Error::SerializationError`], [`Error::IoError`], and
    /// [`Error::ValidationError`].
    Terminal,
    /// Invalid or incomplete configuration.
    ///
    /// Covers [`Error::ConfigError`] and [`Error::NotImplemented`].
    Configuration,
    /// The runtime cannot accept more events until the caller acknowledges what it
    /// already has.
    ///
    /// **This is normal flow control, not a failure.** Retry after calling
    /// [`commit_ack`](crate::CdcRuntime::commit_ack) on the outstanding batch; the
    /// same call will then succeed.
    ///
    /// It is a distinct kind because the alternative misleads: backpressure used to
    /// surface as [`Error::StateError`] and therefore as [`ErrorKind::Terminal`],
    /// documented as *"a permanent problem that retrying will not resolve"*. An
    /// embedder following that guidance shuts the pipeline down on entirely routine
    /// flow control.
    ///
    /// Covers [`Error::Backpressure`].
    Backpressure,
}

impl ErrorKind {
    /// Rank for "which of these failures should decide what the caller does".
    ///
    /// Higher wins. The order is `Transient` < `Backpressure` < `Configuration` <
    /// `Terminal`, which is the order of how much a caller has to change before retrying:
    /// nothing, acknowledge what you have, fix the config, stop.
    ///
    /// Used when several operations fail at once — a fan-out sink flushing every branch —
    /// so the aggregate reports the most severe kind rather than flattening everything to
    /// the worst possible one. Exposed because an embedder aggregating rustcdc errors
    /// alongside its own needs the same rule.
    ///
    /// This is a method rather than an `Ord` impl so the ranking cannot drift with the
    /// enum's declaration order.
    pub const fn severity(self) -> u8 {
        match self {
            Self::Transient => 0,
            Self::Backpressure => 1,
            Self::Configuration => 2,
            Self::Terminal => 3,
        }
    }
}

/// Dedicated error type for event fingerprint failures.
///
/// Returned by [`fingerprint_event_stable`] and [`fingerprint_event_transient`]
/// so callers can distinguish empty-field validation from serialisation failures
/// without inspecting free-form strings.
///
/// [`fingerprint_event_stable`]: crate::core::idempotency::fingerprint_event_stable
/// [`fingerprint_event_transient`]: crate::core::idempotency::fingerprint_event_transient
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FingerprintError {
    /// The event's `source.source_name` field is empty or whitespace.
    #[error("cannot fingerprint event with empty source.source_name")]
    EmptySourceName,
    /// The event's `source.offset` field is empty or whitespace.
    #[error("cannot fingerprint event with empty source.offset")]
    EmptyOffset,
    /// Serialising the event payload for hashing failed.
    #[error("fingerprint serialisation failed: {0}")]
    SerializationFailed(#[from] serde_json::Error),
}

impl From<FingerprintError> for Error {
    fn from(err: FingerprintError) -> Self {
        Self::ValidationError(vec![err.to_string()])
    }
}

/// Top-level error type for rustcdc operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Source-specific failure with no cause classification.
    ///
    /// Treated as [`ErrorKind::Transient`]: the common source failure is a network
    /// blip, and the safe default for an unclassified one is to retry. Use
    /// [`Error::source_error`] when the cause *is* known — an auth failure or a
    /// missing replication slot retried with backoff just delays the page.
    #[error("source error: {0}")]
    SourceError(String),
    /// Source failure with a machine-readable cause.
    ///
    /// Constructed by [`Error::source_error`]. Read the cause back with
    /// [`Error::source_kind`] — it drives retry, alerting and circuit-breaker
    /// decisions without parsing the message.
    #[error("source error [{}]: {message}", kind.as_str())]
    ClassifiedSourceError {
        /// Machine-readable cause classification.
        kind: SourceErrorKind,
        /// Human-readable detail.
        message: String,
    },
    /// An error with additional context, preserving the underlying cause.
    ///
    /// Built by [`Error::context`]. Unlike `format!("...: {e}")` — which flattens the
    /// cause into a string and destroys it — this keeps the original error reachable
    /// through [`std::error::Error::source`], so chain walking and downcasting work.
    ///
    /// **`Display` shows only the outermost context.** That is the `thiserror`
    /// convention, and it means `tracing::error!("{e}")` on a contextual error prints
    /// *"acknowledging batch 7"* and nothing about the disk being full. Use
    /// [`Error::report`] to render the whole chain — that is what an operator needs to
    /// see, and it is what this crate uses at its own logging sites.
    ///
    /// [`Error::kind`] delegates to the innermost cause, so adding context never
    /// changes a retry decision.
    #[error("{context}")]
    Context {
        /// What was being attempted.
        context: String,
        /// The error that caused it.
        #[source]
        source: Box<Error>,
    },
    /// Failure while reading or writing checkpoint state.
    #[error("checkpoint error: {0}")]
    CheckpointError(String),
    /// Schema lookup or DDL processing failure.
    #[error("schema error: {0}")]
    SchemaError(String),
    /// Validation failures with field-scoped details.
    #[error("validation error(s): {0:?}")]
    ValidationError(Vec<String>),
    /// Configuration is invalid or incomplete.
    #[error("configuration error: {0}")]
    ConfigError(String),
    /// I/O failure bubbled up from the standard library.
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    /// Serialization or deserialization failure.
    #[error("serialization error: {0}")]
    SerializationError(String),
    /// Operation exceeded its configured timeout.
    #[error("timeout error: {0}")]
    TimeoutError(String),
    /// Fatal state that requires restart or operator intervention.
    #[error("unrecoverable error: {0}")]
    Unrecoverable(String),
    /// The runtime's in-flight buffer is full; acknowledge outstanding events first.
    ///
    /// Normal flow control, not a failure — see [`ErrorKind::Backpressure`].
    #[error("backpressure: {0}")]
    Backpressure(String),
    /// Several operations failed together, reported under the most severe kind observed.
    ///
    /// Produced where one call drives many fallible things — flushing or closing every
    /// branch of a fan-out sink. Collapsing those into a single fixed variant destroys the
    /// classification the caller retries on: a broker connection reset surfacing from
    /// `flush()` is [`ErrorKind::Transient`] and should be retried, and reporting it as
    /// `StateError` made it [`ErrorKind::Terminal`] and halted the pipeline. Worse, it made
    /// the outcome depend on *where* the failure surfaced — the same reset was retried from
    /// `send()` and fatal from `flush()`, decided by batch boundaries rather than by
    /// anything an operator controls.
    ///
    /// [`Error::kind`] returns `kind`, so the usual `match error.kind()` keeps working.
    #[error("{detail}")]
    Aggregate {
        /// The most severe [`ErrorKind`] among the failures, by [`ErrorKind::severity`].
        kind: ErrorKind,
        /// Rendered per-operation failures, in the order they were attempted.
        detail: String,
    },
    /// Invalid runtime state or illegal transition.
    #[error("state error: {0}")]
    StateError(String),
    /// Failure while applying a transform stage.
    #[error("transform error: {0}")]
    TransformError(String),
    /// Feature not implemented in the current phase.
    #[error("not implemented: {0}")]
    NotImplemented(String),
    /// Source slot/cursor confirmation failed after a durable checkpoint commit.
    ///
    /// The checkpoint **is safe** — replay from the last checkpoint is correct and
    /// will not lose events. Only the source-side replication slot advancement failed.
    ///
    /// Use this variant to distinguish post-commit confirmation failures from
    /// pre-commit source errors that require immediate rollback/replay attention.
    ///
    /// # Handling
    ///
    /// - Under [`crate::PostCommitSourceConfirmPolicy::FailFast`] this error is returned
    ///   to the caller of `commit_ack`. The runtime remains usable — subsequent
    ///   calls to `poll_event_batch` will trigger reconnection and the slot will
    ///   be re-confirmed on the next successful poll cycle.
    /// - Under [`crate::PostCommitSourceConfirmPolicy::Continue`] this variant is never
    ///   returned; failures are logged and silently skipped.
    #[error("post-commit confirm failed (checkpoint is safe — replay is safe): {detail}")]
    PostCommitConfirmFailed {
        /// Always `true`: the checkpoint was durably committed before confirmation
        /// was attempted. Replay from the last checkpoint is safe.
        checkpoint_safe: bool,
        /// Human-readable summary of all confirmation failures in this commit.
        detail: String,
    },
}

impl Error {
    /// Construct a source error with an explicit [`SourceErrorKind`].
    ///
    /// The kind is stored, not formatted into the message, so
    /// [`Error::source_kind`] can read it back. That is the whole point: an embedder
    /// deciding whether to retry, page, or open a circuit breaker must not have to
    /// parse a human-readable string to do it.
    ///
    /// ```
    /// use rustcdc::core::{Error, ErrorKind, SourceErrorKind};
    ///
    /// let error = Error::source_error(SourceErrorKind::AuthFailed, "password rejected");
    /// assert_eq!(error.source_kind(), Some(SourceErrorKind::AuthFailed));
    /// // An auth failure is not worth retrying — it needs an operator.
    /// assert_eq!(error.kind(), ErrorKind::Terminal);
    /// ```
    pub fn source_error(kind: SourceErrorKind, message: impl std::fmt::Display) -> Self {
        Self::ClassifiedSourceError {
            kind,
            message: message.to_string(),
        }
    }

    /// The [`SourceErrorKind`] of a classified source error, following context wrappers.
    ///
    /// Returns `None` for unclassified [`Error::SourceError`] and for every non-source
    /// variant.
    pub fn source_kind(&self) -> Option<SourceErrorKind> {
        match self {
            Self::ClassifiedSourceError { kind, .. } => Some(*kind),
            Self::Context { source, .. } => source.source_kind(),
            _ => None,
        }
    }

    /// Wrap this error with context, keeping the original reachable as a cause.
    ///
    /// Prefer this over `format!("while doing X: {error}")`, which flattens the cause
    /// into a string and makes it unrecoverable for programmatic handling.
    ///
    /// ```
    /// use rustcdc::core::{Error, ErrorKind};
    ///
    /// let error = Error::SourceError("connection reset".into())
    ///     .context("resuming the stream after reconnect");
    ///
    /// assert!(error.to_string().contains("resuming the stream"));
    /// // The cause survives...
    /// assert!(std::error::Error::source(&error).is_some());
    /// // ...and context never changes the retry decision.
    /// assert_eq!(error.kind(), ErrorKind::Transient);
    /// ```
    #[must_use]
    pub fn context(self, context: impl std::fmt::Display) -> Self {
        Self::Context {
            context: context.to_string(),
            source: Box::new(self),
        }
    }

    /// The innermost error in a [`Error::Context`] chain, or `self`.
    pub fn root_cause(&self) -> &Self {
        match self {
            Self::Context { source, .. } => source.root_cause(),
            other => other,
        }
    }

    /// Iterate this error and every cause beneath it, outermost first.
    ///
    /// ```
    /// use rustcdc::Error;
    ///
    /// let error = Error::CheckpointError("disk full".into())
    ///     .context("saving the commit barrier")
    ///     .context("acknowledging batch 7");
    ///
    /// let layers: Vec<String> = error.chain().map(ToString::to_string).collect();
    /// assert_eq!(
    ///     layers,
    ///     [
    ///         "acknowledging batch 7",
    ///         "saving the commit barrier",
    ///         "checkpoint error: disk full",
    ///     ]
    /// );
    /// ```
    pub fn chain(&self) -> ErrorChain<'_> {
        ErrorChain { next: Some(self) }
    }

    /// Render this error and its full cause chain as one line.
    ///
    /// `Display` on the error itself shows only the outermost layer, so a contextual
    /// error logged with `{e}` hides the very thing an operator needs. `report()` joins
    /// the chain with `": "`, innermost cause last:
    ///
    /// ```
    /// use rustcdc::Error;
    ///
    /// let error = Error::CheckpointError("disk full".into())
    ///     .context("saving the commit barrier")
    ///     .context("acknowledging batch 7");
    ///
    /// assert_eq!(error.to_string(), "acknowledging batch 7");
    /// assert_eq!(
    ///     error.report().to_string(),
    ///     "acknowledging batch 7: saving the commit barrier: checkpoint error: disk full",
    /// );
    /// ```
    ///
    /// Prefer this at every site that logs an error for a human:
    /// `tracing::error!(error = %err.report(), "…")`.
    pub fn report(&self) -> ErrorReport<'_> {
        ErrorReport { error: self }
    }

    /// Returns the coarse [`ErrorKind`] category for policy decisions.
    ///
    /// Use this to implement retry logic, circuit-breaker policy, and alerting
    /// without matching on individual [`Error`] variants. Prefer `kind()` over
    /// `is_recoverable()` when you need finer-grained routing between transient,
    /// terminal, and configuration failures.
    ///
    /// Context wrappers are transparent: the kind always comes from the root cause,
    /// so adding context can never turn a retryable failure into a fatal one.
    pub fn kind(&self) -> ErrorKind {
        match self {
            Self::Context { source, .. } => source.kind(),
            Self::SourceError(_) | Self::TimeoutError(_) => ErrorKind::Transient,
            Self::ClassifiedSourceError { kind, .. } => {
                if kind.is_recoverable() {
                    ErrorKind::Transient
                } else {
                    ErrorKind::Terminal
                }
            }
            Self::Backpressure(_) => ErrorKind::Backpressure,
            Self::Aggregate { kind, .. } => *kind,
            Self::ConfigError(_) | Self::NotImplemented(_) => ErrorKind::Configuration,
            Self::Unrecoverable(_)
            | Self::CheckpointError(_)
            | Self::SchemaError(_)
            | Self::StateError(_)
            | Self::TransformError(_)
            | Self::SerializationError(_)
            | Self::IoError(_)
            | Self::ValidationError(_)
            | Self::PostCommitConfirmFailed { .. } => ErrorKind::Terminal,
        }
    }

    /// Did a transform raise this, rather than a sink, a source or the environment?
    ///
    /// Transparent through [`context`](Self::context), like [`kind`](Self::kind). A
    /// pipeline that applies its own error policy to transforms needs to tell a transform's
    /// failure from a sink's when both surface from one `send`, as they do from a
    /// [`FanOutSinkAdapter`](crate::sink::FanOutSinkAdapter) whose children transform.
    ///
    /// ```rust
    /// use rustcdc::Error;
    ///
    /// let failed = Error::TransformError("after.payload is missing".into()).context("child 1");
    /// assert!(failed.is_transform_error());
    /// assert!(!Error::SourceError("reset".into()).is_transform_error());
    /// ```
    pub fn is_transform_error(&self) -> bool {
        match self {
            Self::Context { source, .. } => source.is_transform_error(),
            Self::TransformError(_) => true,
            _ => false,
        }
    }

    /// Is this failure a property of **this event**, rather than of the environment?
    ///
    /// [`kind`](Self::kind) answers "should I retry?". This answers the second question,
    /// and the two are orthogonal: a failure can be permanent because the record is
    /// malformed, or permanent because a credential is wrong, and those want opposite
    /// handling. Only the first may be quarantined.
    ///
    /// # Why this is not a variant of [`ErrorKind`]
    ///
    /// Because it is a different axis. `ErrorKind` says what to *do* — retry, escalate,
    /// fix the config, acknowledge a batch — and every terminal error gives the same
    /// answer there. Splitting `Terminal` in two would put two questions in one enum and
    /// make `Terminal` mean "don't retry, and also environmental", which is not what the
    /// name says.
    ///
    /// # Why it belongs in this crate
    ///
    /// It decides whether it is safe to advance the durable position past an event that
    /// was never delivered — the one decision in a CDC pipeline that silently destroys
    /// data when it is wrong. Getting it wrong in the *permissive* direction is the
    /// failure mode worth naming: quarantining an environmental error drains the entire
    /// change stream into the dead-letter queue, one event at a time, while every health
    /// check reports the pipeline as running. That is the data loss a dead-letter queue
    /// exists to prevent, delivered by the dead-letter queue itself.
    ///
    /// In the library because an embedder writing their own quarantine path otherwise has
    /// only `kind()`, which returns [`ErrorKind::Terminal`] for both halves of exactly the
    /// distinction they need.
    ///
    /// # The default is `false`, deliberately
    ///
    /// An unclassified failure is not attributable to the record. Halting is loud;
    /// quarantining is quiet, and a quiet wrong answer here is undetectable downstream.
    ///
    /// # Recoverable errors answer `false` too
    ///
    /// Not because they are environmental, but because the question does not arise: the
    /// caller retries them, and quarantine is only reached once retrying is off the
    /// table. Test [`kind`](Self::kind) first.
    ///
    /// ```
    /// use rustcdc::core::{Error, ErrorKind};
    ///
    /// // Malformed payload: the same bytes fail identically every time, and the event
    /// // is the thing that is wrong.
    /// let malformed = Error::ValidationError(vec!["row exceeds the column count".into()]);
    /// assert_eq!(malformed.kind(), ErrorKind::Terminal);
    /// assert!(malformed.is_record_attributable());
    ///
    /// // Equally permanent, and not this event's fault — the next event fails the same
    /// // way, so quarantining is how the whole stream is lost.
    /// let revoked = Error::Unrecoverable("topic ACL revoked".into());
    /// assert_eq!(revoked.kind(), ErrorKind::Terminal);
    /// assert!(!revoked.is_record_attributable());
    /// ```
    pub fn is_record_attributable(&self) -> bool {
        match self {
            // Context is transparent: the wrapper adds a message, not a cause.
            Self::Context { source, .. } => source.is_record_attributable(),
            // The envelope failed its own validation contract, or could not be encoded.
            // Both are statements about the payload in hand.
            Self::ValidationError(_) | Self::SerializationError(_) => true,
            // `TransformError` is deliberately **not** here, and it is the closest call.
            // A transform can fail because *this row* holds a value it cannot handle —
            // attributable — or because the rule itself is broken, a WASM module will not
            // instantiate, a key is missing: environmental, and identical for every event
            // that follows. Nothing in the error distinguishes them, and the rule above
            // says an ambiguous failure is not attributable. Transforms also already have
            // their own disposition in `pipeline.transform_error_policy`, which is where
            // an operator says which reading applies to their rules.
            //
            // An aggregate is attributable only if every branch is. One environmental
            // failure in the set means quarantining would advance past that failure too.
            Self::Aggregate { .. } => false,
            // Everything else is the environment: a slot, a socket, a credential, a
            // checkpoint store, a schema registry, a configuration.
            _ => false,
        }
    }

    /// Combine several failures into one, classified by the most severe kind present.
    ///
    /// Returns `Ok(())` when `failures` is empty, so a caller can collect unconditionally
    /// and finish with `Error::aggregate(label, failures)`.
    ///
    /// Each entry is rendered as `"{label}: {error}"`, in the order given.
    pub fn aggregate(failures: Vec<(String, Error)>) -> Result<()> {
        let Some(kind) = failures
            .iter()
            .map(|(_, error)| error.kind())
            .max_by_key(|kind| kind.severity())
        else {
            return Ok(());
        };

        let detail = failures
            .iter()
            .map(|(label, error)| format!("{label}: {error}"))
            .collect::<Vec<_>>()
            .join("; ");

        Err(Self::Aggregate { kind, detail })
    }

    /// Returns whether the error represents a transient source condition worth retrying.
    ///
    /// Equivalent to `self.kind() == ErrorKind::Transient`. Prefer [`Error::kind`]
    /// for new code that needs to distinguish transient from terminal from
    /// configuration failures.
    ///
    /// Only [`Error::SourceError`] and [`Error::TimeoutError`] are considered
    /// recoverable — these are the only variants that can arise from a transient
    /// network or server condition and are meaningful to retry with backoff.
    ///
    /// All other variants (config, validation, serialization, state, etc.) indicate
    /// a permanent problem that retrying will not resolve.
    pub fn is_recoverable(&self) -> bool {
        self.kind() == ErrorKind::Transient
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Self::SerializationError(value.to_string())
    }
}

#[cfg(test)]
mod tests {
    /// The two axes are orthogonal, and the whole point is that `Terminal` spans both
    /// answers. A test that only checked `kind()` would pass with the distinction absent.
    #[test]
    fn record_attribution_is_a_second_axis_that_terminal_does_not_settle() {
        let malformed = Error::ValidationError(vec!["bad row".into()]);
        let environmental = Error::Unrecoverable("topic ACL revoked".into());

        assert_eq!(malformed.kind(), ErrorKind::Terminal);
        assert_eq!(environmental.kind(), ErrorKind::Terminal);
        assert!(malformed.is_record_attributable());
        assert!(
            !environmental.is_record_attributable(),
            "quarantining this drains the whole stream into the DLQ one event at a time"
        );
    }

    /// Serialising an event is a pure function of the event, so a failure is the
    /// record's. One unserialisable row should not halt a pipeline.
    #[test]
    fn a_serialisation_failure_is_the_records_fault() {
        assert!(Error::SerializationError("not representable".into()).is_record_attributable());
    }

    /// The closest call, and it goes the conservative way: a transform failure is
    /// ambiguous between "this row" and "this rule is broken", and an ambiguous failure
    /// must not be quarantined. `pipeline.transform_error_policy` is where that choice
    /// actually belongs.
    #[test]
    fn a_transform_failure_is_ambiguous_and_therefore_not_attributable() {
        assert!(!Error::TransformError("mask failed".into()).is_record_attributable());
    }

    /// An aggregate is only as attributable as its least attributable branch — one
    /// environmental failure in the set means advancing past it loses that failure too.
    #[test]
    fn an_aggregate_is_not_attributable() {
        let aggregate = Error::Aggregate {
            kind: ErrorKind::Terminal,
            detail: "one branch was a revoked credential".into(),
        };
        assert!(!aggregate.is_record_attributable());
    }

    /// Environmental failures are the default, so an unclassified one halts rather than
    /// quietly draining the stream.
    #[test]
    fn the_default_for_an_unclassified_failure_is_not_attributable() {
        for error in [
            Error::StateError("checkpoint store unreachable".into()),
            Error::CheckpointError("slot diverged".into()),
            Error::SchemaError("registry rejected the subject".into()),
            Error::IoError(std::io::Error::other("disk full")),
            Error::ConfigError("missing broker".into()),
            Error::SourceError("connection reset".into()),
            Error::TimeoutError("broker slow".into()),
        ] {
            assert!(
                !error.is_record_attributable(),
                "{error:?} must not be quarantinable"
            );
        }
    }

    /// `Context` adds a message, not a cause, so it must not change the answer.
    #[test]
    fn context_is_transparent_to_record_attribution() {
        let inner = Error::ValidationError(vec!["bad row".into()]);
        let wrapped = inner.context("while encoding for the kafka sink");
        assert!(
            wrapped.is_record_attributable(),
            "wrapping a malformed record in context must not make it environmental"
        );
    }

    use super::{Error, ErrorKind};

    #[test]
    fn recoverable_flag_matches_contract() {
        assert!(Error::SourceError("conn reset".into()).is_recoverable());
        assert!(Error::TimeoutError("deadline exceeded".into()).is_recoverable());
        assert!(!Error::ConfigError("invalid".into()).is_recoverable());
        assert!(!Error::ValidationError(vec!["bad field".into()]).is_recoverable());
        assert!(!Error::CheckpointError("io".into()).is_recoverable());
        assert!(!Error::SchemaError("missing".into()).is_recoverable());
        assert!(!Error::StateError("illegal transition".into()).is_recoverable());
        assert!(!Error::TransformError("crash".into()).is_recoverable());
        assert!(!Error::Unrecoverable("boom".into()).is_recoverable());
    }

    #[test]
    fn post_commit_confirm_failed_is_terminal_and_not_recoverable() {
        let err = Error::PostCommitConfirmFailed {
            checkpoint_safe: true,
            detail: "slot advance failed".into(),
        };
        assert_eq!(err.kind(), ErrorKind::Terminal);
        assert!(!err.is_recoverable());
        // Display must not expose the raw slot name or LSN
        let display = err.to_string();
        assert!(display.contains("checkpoint is safe"));
        assert!(display.contains("replay is safe"));
    }

    #[test]
    fn an_aggregate_reports_the_most_severe_kind_not_the_last_one() {
        // The failure this fixes: a fan-out flush collapsed every branch's error into
        // `StateError`, so a broker reset — `Transient`, and retryable when it surfaces
        // from `send` — came back `Terminal` and halted the pipeline. Which one an
        // operator got depended on batch boundaries.
        let error = Error::aggregate(vec![
            ("route 'a'".into(), Error::SourceError("reset".into())),
            ("route 'b'".into(), Error::TimeoutError("slow".into())),
        ])
        .expect_err("failures aggregate into an error");
        assert_eq!(
            error.kind(),
            ErrorKind::Transient,
            "two transient failures must stay retryable"
        );
        assert!(error.to_string().contains("route 'a': "), "{error}");
        assert!(error.to_string().contains("route 'b': "), "{error}");

        let escalated = Error::aggregate(vec![
            ("route 'a'".into(), Error::SourceError("reset".into())),
            ("route 'b'".into(), Error::StateError("closed".into())),
        ])
        .expect_err("failures aggregate into an error");
        assert_eq!(
            escalated.kind(),
            ErrorKind::Terminal,
            "one genuinely terminal branch must dominate"
        );
    }

    #[test]
    fn aggregating_nothing_is_success() {
        assert!(Error::aggregate(Vec::new()).is_ok());
    }

    #[test]
    fn severity_orders_kinds_by_how_much_the_caller_must_change() {
        assert!(ErrorKind::Transient.severity() < ErrorKind::Backpressure.severity());
        assert!(ErrorKind::Backpressure.severity() < ErrorKind::Configuration.severity());
        assert!(ErrorKind::Configuration.severity() < ErrorKind::Terminal.severity());
    }

    #[test]
    fn error_kind_classifies_all_variants() {
        assert_eq!(Error::SourceError("x".into()).kind(), ErrorKind::Transient);
        assert_eq!(Error::TimeoutError("x".into()).kind(), ErrorKind::Transient);
        assert_eq!(
            Error::ConfigError("x".into()).kind(),
            ErrorKind::Configuration
        );
        assert_eq!(
            Error::NotImplemented("x".into()).kind(),
            ErrorKind::Configuration
        );
        assert_eq!(
            Error::CheckpointError("x".into()).kind(),
            ErrorKind::Terminal
        );
        assert_eq!(Error::SchemaError("x".into()).kind(), ErrorKind::Terminal);
        assert_eq!(Error::StateError("x".into()).kind(), ErrorKind::Terminal);
        assert_eq!(
            Error::TransformError("x".into()).kind(),
            ErrorKind::Terminal
        );
        assert_eq!(Error::Unrecoverable("x".into()).kind(), ErrorKind::Terminal);
        assert_eq!(Error::ValidationError(vec![]).kind(), ErrorKind::Terminal);
        assert_eq!(
            Error::SerializationError("x".into()).kind(),
            ErrorKind::Terminal
        );
    }

    #[test]
    fn is_recoverable_is_consistent_with_kind() {
        let errors = [
            Error::SourceError("x".into()),
            Error::TimeoutError("x".into()),
            Error::ConfigError("x".into()),
            Error::CheckpointError("x".into()),
            Error::StateError("x".into()),
        ];
        for err in &errors {
            assert_eq!(err.is_recoverable(), err.kind() == ErrorKind::Transient);
        }
    }

    #[test]
    fn serde_errors_map_to_serialization_errors() {
        let error = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        assert!(matches!(Error::from(error), Error::SerializationError(_)));
    }

    #[test]
    fn a_classified_source_error_exposes_its_kind_without_string_parsing() {
        // The old constructor formatted the kind into the message and offered no
        // accessor, so the documented promise — "drive retry policy without parsing
        // free-form error strings" — was unachievable by construction.
        use super::SourceErrorKind;

        let error = Error::source_error(SourceErrorKind::SlotNotFound, "slot 'cdc' is gone");
        assert_eq!(error.source_kind(), Some(SourceErrorKind::SlotNotFound));
        assert!(error.to_string().contains("slot_not_found"));
        assert!(error.to_string().contains("slot 'cdc' is gone"));
    }

    #[test]
    fn non_retryable_source_causes_are_terminal_not_transient() {
        // Retrying an auth failure or a dropped replication slot with backoff cannot
        // succeed; it only delays the operator page.
        use super::SourceErrorKind::*;

        for kind in [AuthFailed, SchemaMismatch, SlotNotFound, SlotInvalidated] {
            let error = Error::source_error(kind, "x");
            assert_eq!(error.kind(), ErrorKind::Terminal, "{kind:?}");
            assert!(!error.is_recoverable(), "{kind:?}");
        }
        for kind in [NetworkTransient, QuotaExceeded, Unknown] {
            let error = Error::source_error(kind, "x");
            assert_eq!(error.kind(), ErrorKind::Transient, "{kind:?}");
        }
    }

    #[test]
    fn an_invalidated_slot_is_its_own_terminal_kind() {
        // A lost slot is not a missing one: the slot is still there and recreating it is
        // not the remedy. The label is what alert routing keys on.
        use super::SourceErrorKind;

        let kind = SourceErrorKind::SlotInvalidated;
        assert_eq!(kind.as_str(), "slot_invalidated");
        assert!(!kind.is_recoverable());
        assert_ne!(kind, SourceErrorKind::SlotNotFound);
        let error = Error::source_error(kind, "slot 'cdc' was invalidated");
        assert_eq!(error.source_kind(), Some(kind));
        assert_eq!(error.kind(), ErrorKind::Terminal);
    }

    #[test]
    fn context_preserves_the_cause_and_the_retry_decision() {
        let error = Error::CheckpointError("disk full".into())
            .context("saving the commit barrier")
            .context("acknowledging batch 7");

        assert_eq!(error.to_string(), "acknowledging batch 7");
        assert_eq!(
            error.kind(),
            ErrorKind::Terminal,
            "context must not change classification"
        );
        assert!(matches!(error.root_cause(), Error::CheckpointError(_)));

        // The chain is walkable via std::error::Error::source.
        let mut depth = 0;
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        while let Some(err) = current {
            depth += 1;
            current = err.source();
        }
        assert_eq!(depth, 3, "two context frames plus the root cause");
    }

    #[test]
    fn source_kind_is_visible_through_context_frames() {
        use super::SourceErrorKind;

        let error = Error::source_error(SourceErrorKind::AuthFailed, "denied")
            .context("connecting to the source");
        assert_eq!(error.source_kind(), Some(SourceErrorKind::AuthFailed));
        assert_eq!(error.kind(), ErrorKind::Terminal);
    }
}

/// Iterator over an [`Error`] and its causes, outermost first.
///
/// Created by [`Error::chain`].
#[derive(Debug, Clone)]
pub struct ErrorChain<'a> {
    next: Option<&'a Error>,
}

impl<'a> Iterator for ErrorChain<'a> {
    type Item = &'a Error;

    fn next(&mut self) -> Option<Self::Item> {
        let current = self.next?;
        self.next = match current {
            Error::Context { source, .. } => Some(source.as_ref()),
            _ => None,
        };
        Some(current)
    }
}

impl std::iter::FusedIterator for ErrorChain<'_> {}

/// One-line rendering of an [`Error`] and its full cause chain.
///
/// Created by [`Error::report`]. See that method for why `Display` on the error alone is
/// not enough.
#[derive(Debug, Clone, Copy)]
pub struct ErrorReport<'a> {
    error: &'a Error,
}

impl std::fmt::Display for ErrorReport<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut first = true;
        for layer in self.error.chain() {
            if !first {
                formatter.write_str(": ")?;
            }
            write!(formatter, "{layer}")?;
            first = false;
        }
        Ok(())
    }
}

#[cfg(test)]
mod report_tests {
    use super::*;

    #[test]
    fn a_bare_error_reports_as_itself() {
        let error = Error::CheckpointError("disk full".into());
        assert_eq!(error.report().to_string(), "checkpoint error: disk full");
        assert_eq!(error.chain().count(), 1);
    }

    #[test]
    fn display_alone_hides_the_cause_which_is_why_report_exists() {
        // This asserts the defect that motivated `report()`: `tracing::error!("{e}")` on a
        // contextual error prints the context and nothing about what actually went wrong.
        let error = Error::CheckpointError("disk full".into()).context("saving the barrier");
        assert_eq!(error.to_string(), "saving the barrier");
        assert!(
            !error.to_string().contains("disk full"),
            "if Display ever starts including the cause, `report()` would double-print it"
        );
        assert!(error.report().to_string().contains("disk full"));
    }

    #[test]
    fn the_alternate_flag_does_not_walk_the_chain() {
        // `{:#}`-style chain printers do not work: thiserror does not implement
        // alternate-flag chaining, so `{:#}` is identical to `{}`. Pinned so the docs
        // cannot quietly claim otherwise.
        let error = Error::CheckpointError("disk full".into()).context("saving the barrier");
        assert_eq!(format!("{error:#}"), format!("{error}"));
    }

    #[test]
    fn the_chain_is_ordered_outermost_first() {
        let error = Error::SourceError("connection reset".into())
            .context("reading the binlog")
            .context("polling for events");
        let layers: Vec<String> = error.chain().map(ToString::to_string).collect();
        assert_eq!(layers.len(), 3);
        assert_eq!(layers[0], "polling for events");
        assert!(layers[2].contains("connection reset"));
    }

    #[test]
    fn report_preserves_the_retry_classification() {
        // Context must never change a retry decision — a rendering helper least of all.
        let transient = Error::SourceError("connection reset".into());
        let kind = transient.kind();
        let wrapped = transient.context("reading the binlog");
        assert_eq!(wrapped.kind(), kind);
        assert!(wrapped.report().to_string().contains("connection reset"));
    }

    #[test]
    fn the_chain_terminates_on_a_non_context_error() {
        // A missing terminator would loop forever on the innermost error.
        let error = Error::ConfigError("bad port".into())
            .context("a")
            .context("b");
        assert_eq!(error.chain().count(), 3);
    }
}

/// Render a foreign error together with its own cause chain.
///
/// # Why this exists
///
/// Connector code flattens third-party errors into a message string. Many of those types
/// have a `Display` that names only the operation and keeps the real cause behind
/// [`std::error::Error::source`] — `tokio_postgres::Error` renders as
/// *"error connecting to server"* whether the socket was refused, the DNS lookup failed,
/// or the handshake timed out. Formatting it with `{error}` throws away the one detail an
/// operator needs.
///
/// This walks the chain and joins it, so the flattened message keeps what the type's own
/// `Display` dropped.
///
/// ```
/// use rustcdc::core::render_error_chain;
///
/// #[derive(Debug)]
/// struct Outer;
/// impl std::fmt::Display for Outer {
///     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
///         f.write_str("error connecting to server")
///     }
/// }
/// impl std::error::Error for Outer {
///     fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
///         Some(&Inner)
///     }
/// }
///
/// #[derive(Debug)]
/// struct Inner;
/// impl std::fmt::Display for Inner {
///     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
///         f.write_str("Connection refused (os error 61)")
///     }
/// }
/// impl std::error::Error for Inner {}
///
/// assert_eq!(
///     render_error_chain(&Outer),
///     "error connecting to server: Connection refused (os error 61)",
/// );
/// ```
pub fn render_error_chain(error: &dyn std::error::Error) -> String {
    let mut rendered = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        // Some libraries already fold the cause into their own Display; repeating it
        // produces "Input/output error: Input/output error: …".
        if !rendered.ends_with(&text) {
            rendered.push_str(": ");
            rendered.push_str(&text);
        }
        source = cause.source();
    }
    rendered
}

#[cfg(test)]
mod render_chain_tests {
    use super::render_error_chain;
    use std::error::Error as StdError;
    use std::fmt;

    #[derive(Debug)]
    struct Layer {
        message: &'static str,
        cause: Option<Box<Layer>>,
    }

    impl fmt::Display for Layer {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.message)
        }
    }

    impl StdError for Layer {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            self.cause
                .as_ref()
                .map(|cause| cause.as_ref() as &(dyn StdError + 'static))
        }
    }

    fn layer(message: &'static str, cause: Option<Layer>) -> Layer {
        Layer {
            message,
            cause: cause.map(Box::new),
        }
    }

    #[test]
    fn a_hidden_cause_is_surfaced() {
        // The defect this exists for: `tokio_postgres::Error` displays only the operation.
        let error = layer(
            "error connecting to server",
            Some(layer("Connection refused (os error 61)", None)),
        );
        assert_eq!(
            render_error_chain(&error),
            "error connecting to server: Connection refused (os error 61)"
        );
    }

    #[test]
    fn an_error_with_no_cause_renders_unchanged() {
        assert_eq!(
            render_error_chain(&layer("plain failure", None)),
            "plain failure"
        );
    }

    #[test]
    fn a_cause_already_folded_into_display_is_not_repeated() {
        // `mysql_async` renders "Input/output error: <io>" and also exposes the io error
        // as its source; naive joining yields "Input/output error: X: X".
        let error = layer(
            "Input/output error: Connection refused",
            Some(layer("Connection refused", None)),
        );
        assert_eq!(
            render_error_chain(&error),
            "Input/output error: Connection refused"
        );
    }

    #[test]
    fn deep_chains_are_walked_to_the_bottom() {
        let error = layer("a", Some(layer("b", Some(layer("c", None)))));
        assert_eq!(render_error_chain(&error), "a: b: c");
    }
}
