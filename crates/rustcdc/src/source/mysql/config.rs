use std::fmt;

#[cfg(feature = "tls")]
use std::path::Path;

#[cfg(feature = "tls")]
use mysql_async::SslOpts;

use crate::core::{Error, Result, SecretString, TransportConfig};

use super::{
    DatabaseAuthMode, MAX_EVENTS_PER_POLL, MysqlSourceConfig, STREAM_POLL_INTERVAL_MS, ServerFlavor,
};

const MAX_CONN_TIMEOUT_SECS: u64 = 300;
const MAX_STREAM_POLL_INTERVAL_MS: u64 = 60_000;
const MAX_MAX_EVENTS_PER_POLL: usize = 100_000;

impl fmt::Debug for MysqlSourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("MysqlSourceConfig");
        debug
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"***redacted***")
            .field("auth_mode", &self.auth_mode)
            .field("database", &self.database)
            .field("server_id", &self.server_id)
            .field("gtid_mode_enabled", &self.gtid_mode_enabled)
            .field("binlog_format_check", &self.binlog_format_check)
            .field("conn_timeout_secs", &self.conn_timeout_secs)
            .field("stream_poll_interval_ms", &self.stream_poll_interval_ms)
            .field("max_events_per_poll", &self.max_events_per_poll);
        debug.field("transport", &self.transport);
        debug.finish()
    }
}

impl Default for MysqlSourceConfig {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: Self::default_port(),
            user: String::new(),
            password: SecretString::default(),
            auth_mode: DatabaseAuthMode::Password,
            database: String::new(),
            // server_id = 0 is deliberately unset. MySQL treats 0 as "not assigned"
            // and rustcdc's validate() rejects it with a clear error, forcing the
            // operator to choose a cluster-unique value before connecting.
            // Auto-generation was removed because PID-hash collisions caused silent
            // event loss in multi-instance deployments with no recoverable signal.
            server_id: 0,
            gtid_mode_enabled: false,
            binlog_format_check: Self::default_binlog_format_check(),
            transport: TransportConfig::default(),
            conn_timeout_secs: Self::default_conn_timeout_secs(),
            stream_poll_interval_ms: Self::default_stream_poll_interval_ms(),
            max_events_per_poll: Self::default_max_events_per_poll(),
            table_include_list: Vec::new(),
            table_exclude_list: Vec::new(),
            server_flavor: ServerFlavor::Mysql,
            handoff_overlap_drain_budget_ms: Self::default_handoff_overlap_drain_budget_ms(),
            transaction_buffer_bytes: Self::default_transaction_buffer_bytes(),
        }
    }
}

impl MysqlSourceConfig {
    /// Return the connector source type string.
    ///
    /// Returns `"mysql"` for standard MySQL connections and `"mariadb"` when
    /// `server_flavor` is `ServerFlavor::MariaDb`.
    pub fn source_type(&self) -> &'static str {
        self.server_flavor.source_name()
    }

    /// Default wall-clock budget for handoff overlap drain: 8 × the default
    /// stream poll interval (8 × 50 ms = 400 ms). Used as the serde `default`
    /// when deserializing configs that predate this field.
    pub const fn default_handoff_overlap_drain_budget_ms() -> u64 {
        STREAM_POLL_INTERVAL_MS * 8
    }

    /// 256 MiB of one open transaction's events held before its XID.
    pub const fn default_transaction_buffer_bytes() -> u64 {
        256 * 1024 * 1024
    }

    /// Default for `binlog_format_check`: on. The serde `default` for the field.
    pub const fn default_binlog_format_check() -> bool {
        true
    }

    /// Default server port (3306). The serde `default` for the field.
    pub const fn default_port() -> u16 {
        3306
    }

    /// Default connection timeout (30 s). The serde `default`, so a config that
    /// omits the field gets the documented value rather than a missing-field error.
    pub const fn default_conn_timeout_secs() -> u64 {
        30
    }

    /// Default stream poll interval. The serde `default` for the field.
    pub const fn default_stream_poll_interval_ms() -> u64 {
        STREAM_POLL_INTERVAL_MS
    }

    /// Default per-poll event cap. The serde `default` for the field.
    pub const fn default_max_events_per_poll() -> usize {
        MAX_EVENTS_PER_POLL
    }

    /// Enable AWS IAM token-based database authentication mode.
    #[must_use]
    pub fn with_aws_iam_auth(mut self) -> Self {
        self.auth_mode = DatabaseAuthMode::AwsIamToken;
        self
    }

    /// Enable static password database authentication mode.
    #[must_use]
    pub fn with_password_auth(mut self) -> Self {
        self.auth_mode = DatabaseAuthMode::Password;
        self
    }

    /// Set plaintext transport explicitly.
    #[must_use]
    pub fn with_plaintext_transport(mut self) -> Self {
        self.transport = TransportConfig::plaintext();
        self
    }

    /// Set TLS transport explicitly.
    #[must_use]
    pub fn with_tls_transport(mut self) -> Self {
        self.transport = TransportConfig::tls();
        self
    }

    /// Validate structural configuration values.
    ///
    /// This method validates all fields that do not require secret resolution
    /// (host, port, user, transport paths, policy bounds). It intentionally does
    /// **not** call `password.resolve()` so that configs using provider-backed or
    /// callback-backed secrets remain valid even when the secret provider is
    /// unavailable at config construction time.
    ///
    /// Password presence is verified at `connect()` time instead.
    pub fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() {
            return Err(Error::ConfigError("mysql host must not be empty".into()));
        }
        if self.port == 0 {
            return Err(Error::ConfigError(
                "mysql port must be greater than zero".into(),
            ));
        }
        if self.user.trim().is_empty() {
            return Err(Error::ConfigError("mysql user must not be empty".into()));
        }
        // For inline secrets we can check emptiness without triggering provider I/O.
        // Deferred secrets (provider/callback) are validated at connect time.
        if let Ok(pw) = self.password.expose_secret()
            && pw.trim().is_empty()
        {
            return Err(Error::ConfigError(
                "mysql password must not be empty".into(),
            ));
        }
        if matches!(self.auth_mode, DatabaseAuthMode::AwsIamToken) && !self.transport.is_tls() {
            return Err(Error::ConfigError(
                "mysql auth_mode=aws_iam_token requires TLS transport".into(),
            ));
        }
        if self.database.trim().is_empty() {
            return Err(Error::ConfigError(
                "mysql database must not be empty".into(),
            ));
        }
        if self.server_id == 0 {
            return Err(Error::ConfigError(
                "mysql server_id must be set explicitly to a cluster-unique value in \
                 [1, 4294967295]. The default of 0 is intentionally unset — \
                 MySQL silently evicts any existing replica that shares your server_id, \
                 causing silent event loss. See the rustcdc docs for server_id \
                 uniqueness requirements."
                    .into(),
            ));
        }
        if self.conn_timeout_secs == 0 {
            return Err(Error::ConfigError(
                "mysql conn_timeout_secs must be greater than zero".into(),
            ));
        }
        if self.conn_timeout_secs > MAX_CONN_TIMEOUT_SECS {
            return Err(Error::ConfigError(format!(
                "mysql conn_timeout_secs must be less than or equal to {MAX_CONN_TIMEOUT_SECS}"
            )));
        }
        if self.stream_poll_interval_ms == 0 {
            return Err(Error::ConfigError(
                "mysql stream_poll_interval_ms must be greater than zero".into(),
            ));
        }
        if self.stream_poll_interval_ms > MAX_STREAM_POLL_INTERVAL_MS {
            return Err(Error::ConfigError(format!(
                "mysql stream_poll_interval_ms must be less than or equal to {MAX_STREAM_POLL_INTERVAL_MS}"
            )));
        }
        if self.max_events_per_poll == 0 {
            return Err(Error::ConfigError(
                "mysql max_events_per_poll must be greater than zero".into(),
            ));
        }
        if self.transaction_buffer_bytes == 0 {
            return Err(Error::ConfigError(
                "mysql transaction_buffer_bytes must be greater than zero".into(),
            ));
        }
        if self.max_events_per_poll > MAX_MAX_EVENTS_PER_POLL {
            return Err(Error::ConfigError(format!(
                "mysql max_events_per_poll must be less than or equal to {MAX_MAX_EVENTS_PER_POLL}"
            )));
        }
        if let TransportConfig::Tls {
            ca_cert_path,
            client_cert_path,
            client_key_path,
            ..
        } = &self.transport
        {
            #[cfg(not(feature = "tls"))]
            {
                let _ = ca_cert_path;
                return Err(Error::ConfigError(
                    "mysql connector requires crate feature 'tls' for TLS transport".into(),
                ));
            }

            #[cfg(feature = "tls")]
            {
                let _ = (client_cert_path, client_key_path);
                if let Some(ca_path) = ca_cert_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|path| !path.is_empty())
                    && !Path::new(ca_path).exists()
                {
                    return Err(Error::ConfigError(format!(
                        "mysql tls_ca_cert_path does not exist: {ca_path}"
                    )));
                }
                match (client_cert_path.as_deref(), client_key_path.as_deref()) {
                    (Some(_), None) => {
                        return Err(Error::ConfigError(
                            "mysql mTLS: client_cert_path requires client_key_path".into(),
                        ));
                    }
                    (None, Some(_)) => {
                        return Err(Error::ConfigError(
                            "mysql mTLS: client_key_path requires client_cert_path".into(),
                        ));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Build typed options for connection pooling.
    pub(super) fn build_pool_opts(&self) -> Result<mysql_async::Opts> {
        self.transport
            .warn_if_insecure(self.server_flavor.source_name());
        let builder = mysql_async::OptsBuilder::default()
            .ip_or_hostname(self.host.clone())
            .tcp_port(self.port)
            .user(Some(self.user.clone()))
            .pass(Some(self.password.resolve()?))
            .db_name(Some(self.database.clone()))
            // A `TIMESTAMP` is read back in the session time zone, with no offset in the
            // value. Pinned to UTC so a snapshot row names the same instant the binlog does,
            // whatever the server's or the user's default; `setup` re-runs after a reset.
            .setup(vec!["SET time_zone = '+00:00'"]);

        #[cfg(feature = "tls")]
        let builder = if self.transport.is_tls() {
            // `mysql_async` builds its own TLS stack from `SslOpts` and offers no way
            // to inject a pre-built `rustls::ClientConfig`. Silently ignoring an
            // injected one is the dangerous option: `is_tls()` still reports `true`,
            // every health check passes, and an operator who supplied a
            // certificate-pinning verifier (the documented use case) has silently been
            // downgraded to system-root verification — which is exactly the check
            // pinning exists to strengthen against a rogue or compromised CA.
            if matches!(self.transport, TransportConfig::RustlsConfig { .. }) {
                return Err(Error::ConfigError(
                    "mysql transport was given a pre-built rustls ClientConfig \
                     (TransportConfig::RustlsConfig), but the MySQL driver constructs its own \
                     TLS stack and cannot consume one. Applying it is impossible, and ignoring \
                     it would silently discard whatever the config carries — commonly a \
                     certificate-pinning verifier or an HSM-backed client certificate — while \
                     still reporting TLS as enabled. Use TransportConfig::tls(), \
                     tls_with_ca_cert_path(...) or mtls(...) for MySQL instead."
                        .into(),
                ));
            }
            ensure_process_crypto_provider();
            let ssl_opts = self.build_ssl_opts()?;
            builder.ssl_opts(Some(ssl_opts))
        } else {
            builder
        };

        Ok(mysql_async::Opts::from(builder))
    }

    #[cfg(feature = "tls")]
    fn build_ssl_opts(&self) -> Result<SslOpts> {
        let mut ssl_opts = SslOpts::default();

        if self.transport.allow_invalid_certificates() {
            ssl_opts = ssl_opts.with_danger_accept_invalid_certs(true);
        }
        if self.transport.allow_invalid_hostnames() {
            ssl_opts = ssl_opts.with_danger_skip_domain_validation(true);
        }

        if let Some(ca_path) = self.transport.ca_cert_path() {
            let ca_bytes = std::fs::read(ca_path).map_err(|error| {
                Error::ConfigError(format!(
                    "failed to read mysql tls_ca_cert_path '{}': {error}",
                    ca_path
                ))
            })?;
            ssl_opts = ssl_opts.with_root_certs(vec![ca_bytes.into()]);
        }

        if let (Some(cert_path), Some(key_path)) = (
            self.transport.client_cert_path(),
            self.transport.client_key_path(),
        ) {
            let identity = mysql_async::ClientIdentity::new(
                std::path::Path::new(cert_path).to_path_buf().into(),
                std::path::Path::new(key_path).to_path_buf().into(),
            );
            ssl_opts = ssl_opts.with_client_identity(Some(identity));
        }

        Ok(ssl_opts)
    }

    /// Verify that the target MySQL/MariaDB instance is currently acting as a primary
    /// (i.e. is not a read-only replica).
    ///
    /// Issues a single `SELECT @@global.read_only` query: if the variable is `0`
    /// the server is a primary and this method returns `Ok(true)`. If it is `1`
    /// the server is read-only (replica/standby) and this method returns `Ok(false)`.
    ///
    /// CDC requires write access for binlog replication. Call this before creating
    /// or resuming a replication stream whenever topology changes are possible.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SourceError`] if the connection or query fails.
    pub async fn check_is_primary(&self) -> Result<bool> {
        use mysql_async::{Pool, prelude::Queryable as _};

        let opts = self.build_pool_opts()?;
        let pool = Pool::new(opts);
        // A local pool, built and discarded per call, so its credential is always fresh —
        // this path is unaffected by the pool-credential constraint in `connections.rs`.
        let mut conn = pool.get_conn().await.map_err(|e| {
            Error::SourceError(format!("check_is_primary: mysql connection failed: {e}"))
        })?;

        let row: mysql_async::Row = conn
            .query_first("SELECT @@global.read_only")
            .await
            .map_err(|e| Error::SourceError(format!("check_is_primary: query failed: {e}")))?
            .ok_or_else(|| {
                Error::SourceError("check_is_primary: @@global.read_only returned no rows".into())
            })?;

        let read_only: u8 = row.get(0).ok_or_else(|| {
            Error::SourceError(
                "check_is_primary: could not read @@global.read_only column value".into(),
            )
        })?;

        // Disconnect the pool cleanly before returning.
        pool.disconnect().await.ok();

        Ok(read_only == 0)
    }
}

/// `mysql_async` builds its TLS client from rustls's process-default provider and takes no
/// other. rustls installs that default itself only when exactly one provider is linked, and a
/// dependent that also enables `ring` makes the first MySQL TLS connection panic. Installing
/// `aws-lc-rs` — the provider every other connector uses — only when nothing is installed
/// leaves an embedder's earlier choice in place.
#[cfg(feature = "tls")]
fn ensure_process_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Losing a race to another installer is fine: a default exists either way.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}
