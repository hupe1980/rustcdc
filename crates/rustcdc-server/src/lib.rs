#![forbid(unsafe_code)]

//! # Connector features
//!
//! Source connectors are opt-in cargo features (`postgres`, `mysql`, `sqlserver`), so a
//! deployment links only the drivers it uses, and audits and patches only those.
//!
//! **At least one is required.** A binary with no source connector cannot capture
//! anything: every config would be rejected by `reject_uncompiled_source_driver`, and the
//! failure would arrive at startup in production rather than at build time. Refusing to
//! compile is the earlier and louder of the two.
// The default trait-solver depth of 128 is not enough to prove that the admin Kafka
// signal-ingress worker's `tokio::spawn` future is `Send`. The obligation unwinds through
// krafka 0.22's `Consumer::poll` — task-local lock tracking wrapping a `poll_fn` over a
// `JoinAll` of per-broker fetches — and overflows before it lands.
//
// Nightly's `recursion_depth_exceeding_limit` lint reports that overflow, and CI's
// `RUSTFLAGS: -D warnings` makes it fatal in the fuzz job, the only job on nightly. 256 is
// the compiler's own suggestion, and it *proves* the bound rather than muting the report:
// `#[allow]` would leave the future unproven and the failure waiting for the day the lint
// stops being future-compat (rust-lang/rust#159228).
#![recursion_limit = "256"]

#[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlserver")))]
compile_error!(
    "rustcdc-server needs at least one source connector, and this build has none. \
     Enable one of `postgres` (the default), `mysql` (MySQL + MariaDB) or `sqlserver` — \
     e.g. `cargo build --no-default-features --features mysql`, or `--all-features` for \
     every connector. A binary with no connector would reject every configuration at \
     startup."
);

pub mod admin;
pub mod cli;
pub mod codec;
pub mod commands;
pub mod config;
pub mod dlq;
pub mod error;
pub mod lineage;
/// The OAuth 2 `client_credentials` exchange the registry and the Iceberg catalog share.
pub(crate) mod oauth;
/// Secret redaction for the `/status` config snapshot.
///
/// Public so the randomised property suite in `tests/fuzz_properties.rs` and the
/// `fuzz/` targets can reach it. The crate is `publish = false`, so this widens no
/// external API — and the alternative, a test-only re-export, hides the one function
/// whose correctness a reader most needs to be able to find.
pub mod redaction;

pub mod pipeline;
/// The RFC 3339 renderings the admin API, audit chain and token manifests put on the wire.
pub mod rfc3339;
/// The capture pipeline's engine, extracted from `commands/`.
pub mod runtime;
pub mod sink;
/// Byte-bounded truncation that cannot panic on a character boundary.
pub(crate) mod text;

pub mod state;
pub mod telemetry;
pub mod token_manifest_policy;
/// How a Kafka topic name is derived from an event: literal names and `${schema}` /
/// `${table}` templates, with one parser shared by config validation, preflight and the
/// hot path.
pub mod topic;
/// [Standard Webhooks](https://www.standardwebhooks.com/) request signing for the HTTP
/// sink: `webhook-id` / `webhook-timestamp` / `webhook-signature`, HMAC-SHA256 or ed25519.
pub mod webhook;
