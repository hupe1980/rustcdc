#![cfg(feature = "tls")]
//! Installs a process-default rustls crypto provider for tests that need one.
//!
//! # Why a test needs this when the library does not
//!
//! `rustcdc` builds its own TLS clients through `ClientConfig::builder_with_provider`, and the
//! MySQL connector, whose driver reads only the process default, installs `aws-lc-rs` when nothing
//! is installed. `mysql_connection_integration` deliberately does not call this helper, so it
//! exercises that path.
//!
//! `sqlx` — which these suites use to *drive* the database, separately from the connector under
//! test — does rely on the default. rustls resolves that default automatically only when exactly
//! one provider feature is enabled; a dependency that also enables `ring` leaves it unable to
//! choose, and it panics:
//!
//! ```text
//! Could not automatically determine the process-level CryptoProvider from Rustls crate features.
//! ```
//!
//! Installing the provider explicitly removes the dependence on the feature combination.
//! `aws-lc-rs` matches what the library itself uses, so a test and the connector it exercises
//! agree on the crypto backend.

/// Install `aws-lc-rs` as the process-default rustls provider, once per test binary.
///
/// Idempotent and safe to call from every test in a binary: the first call wins and later ones
/// observe that a default is already installed. Call it before the first `sqlx` connection.
#[allow(dead_code)]
pub fn install_rustls_provider() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // An error here means another provider was installed first, which is equally fine — the
        // point is only that *a* default exists before sqlx looks for one.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}
