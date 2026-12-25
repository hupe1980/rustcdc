use super::pg_error::PgError;
use std::{fmt, time::Duration};

#[cfg(feature = "tls")]
use std::path::Path;

use tokio_postgres::Config as PgConnectConfig;

/// Session settings every connection this connector opens carries, replication or SQL.
///
/// Every column value reaches a consumer as PostgreSQL's text output, and that text follows
/// the session: `DateStyle = 'SQL, DMY'` writes `02/01/2024`, a server `TimeZone` writes each
/// `timestamptz` in local time, `bytea_output = 'escape'` writes octal escapes, and
/// `extra_float_digits` below 1 rounds a `double precision`. Pinned so the text is one
/// format whatever the server or the role defaults to; the snapshot's `format('%s', …)` and
/// pgoutput's output functions both read them.
pub(in crate::source::postgres) const SESSION_SETTINGS: &[(&str, &str)] = &[
    ("DateStyle", "ISO"),
    ("IntervalStyle", "postgres"),
    ("TimeZone", "UTC"),
    ("bytea_output", "hex"),
    ("extra_float_digits", "3"),
];

/// [`SESSION_SETTINGS`] as the `options` startup parameter: `-c name=value` each.
pub(in crate::source::postgres) fn session_options() -> String {
    SESSION_SETTINGS
        .iter()
        .map(|(name, value)| format!("-c {name}={value}"))
        .collect::<Vec<_>>()
        .join(" ")
}

use crate::core::{Error, Result, SecretString, TransportConfig};

use super::WalTransport;
use super::{DatabaseAuthMode, MAX_EVENTS_PER_POLL, PostgresSourceConfig, STREAM_POLL_INTERVAL_MS};

const MAX_CONN_TIMEOUT_SECS: u64 = 300;
const MAX_STREAM_POLL_INTERVAL_MS: u64 = 60_000;
const MAX_MAX_EVENTS_PER_POLL: usize = 100_000;

impl fmt::Debug for PostgresSourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("PostgresSourceConfig");
        debug
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"***redacted***")
            .field("auth_mode", &self.auth_mode)
            .field("database", &self.database)
            .field("replication_slot_name", &self.replication_slot_name)
            .field("publication_name", &self.publication_name)
            .field("conn_timeout_secs", &self.conn_timeout_secs)
            .field("stream_poll_interval_ms", &self.stream_poll_interval_ms)
            .field("max_events_per_poll", &self.max_events_per_poll)
            .field(
                "slot_idle_advance_interval_ms",
                &self.slot_idle_advance_interval_ms,
            );
        debug.field("transport", &self.transport);
        debug.finish()
    }
}

impl Default for PostgresSourceConfig {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: Self::default_port(),
            user: String::new(),
            password: SecretString::default(),
            auth_mode: DatabaseAuthMode::Password,
            database: String::new(),
            replication_slot_name: String::new(),
            publication_name: String::new(),
            transport: TransportConfig::default(),
            conn_timeout_secs: Self::default_conn_timeout_secs(),
            stream_poll_interval_ms: Self::default_stream_poll_interval_ms(),
            max_events_per_poll: Self::default_max_events_per_poll(),
            table_include_list: Vec::new(),
            table_exclude_list: Vec::new(),
            slot_idle_advance_interval_ms: Self::default_slot_idle_advance_interval_ms(),
            // Safe default: never auto-create. See the field docs — a slot that
            // disappeared mid-life is a data-loss event, not a provisioning gap.
            create_replication_slot_if_missing: false,
            // Off by default so the connector works against PostgreSQL 16 and earlier.
            failover_slot: false,
            // The protocol logical replication was designed around. `SqlPeek` is the
            // fallback where a replication connection cannot be opened, behind a pooler say.
            wal_transport: WalTransport::StreamingReplication,
            reselect_unavailable_columns: false,
            capture_logical_messages: false,
            origin: super::PostgresOrigin::Any,
            slot_state_sample_interval_ms: None,
            stream_in_progress_transactions: Self::default_stream_in_progress_transactions(),
            stream_buffer_memory_bytes: Self::default_stream_buffer_memory_bytes(),
            stream_spill_directory: None,
            transaction_buffer_bytes: Self::default_transaction_buffer_bytes(),
        }
    }
}

impl PostgresSourceConfig {
    /// Return the connector name used by the source abstraction.
    pub const fn source_type() -> &'static str {
        "postgres"
    }

    /// Default idle WAL advance interval (30 s). Used as the serde `default`
    /// when deserializing configs that predate this field.
    pub const fn default_slot_idle_advance_interval_ms() -> u64 {
        30_000
    }

    /// Default server port (5432). The serde `default` for the field.
    pub const fn default_port() -> u16 {
        5432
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

    /// Streaming of in-progress transactions is on unless turned off.
    pub const fn default_stream_in_progress_transactions() -> bool {
        true
    }

    /// 64 MiB of streamed transactions in memory before one spills.
    pub const fn default_stream_buffer_memory_bytes() -> u64 {
        64 * 1024 * 1024
    }

    /// Fingerprint of what this source captures: an in-transaction checkpoint position counts
    /// events under it. See [`crate::checkpoint::TransactionResume::filter`].
    pub(crate) fn capture_filter_fingerprint(&self) -> String {
        let flags = vec![
            self.publication_name.clone(),
            self.capture_logical_messages.to_string(),
            format!("{:?}", self.origin),
        ];
        crate::source::transaction::capture_filter_fingerprint(&[
            &self.table_include_list,
            &self.table_exclude_list,
            &flags,
        ])
    }

    /// 256 MiB of one open transaction's events held before its commit.
    pub const fn default_transaction_buffer_bytes() -> u64 {
        256 * 1024 * 1024
    }

    /// The directory streamed transactions spill to.
    pub fn stream_spill_directory(&self) -> std::path::PathBuf {
        self.stream_spill_directory
            .clone()
            .unwrap_or_else(std::env::temp_dir)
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
    /// Does **not** resolve deferred secrets. Password presence for
    /// provider-backed or callback-backed secrets is verified at connect time.
    pub fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() {
            return Err(Error::ConfigError("postgres host must not be empty".into()));
        }
        if self.port == 0 {
            return Err(Error::ConfigError(
                "postgres port must be greater than zero".into(),
            ));
        }
        if self.user.trim().is_empty() {
            return Err(Error::ConfigError("postgres user must not be empty".into()));
        }
        if let Ok(pw) = self.password.expose_secret()
            && pw.trim().is_empty()
        {
            return Err(Error::ConfigError(
                "postgres password must not be empty".into(),
            ));
        }
        if matches!(self.auth_mode, DatabaseAuthMode::AwsIamToken) && !self.transport.is_tls() {
            return Err(Error::ConfigError(
                "postgres auth_mode=aws_iam_token requires TLS transport".into(),
            ));
        }
        if self.database.trim().is_empty() {
            return Err(Error::ConfigError(
                "postgres database must not be empty".into(),
            ));
        }
        if self.replication_slot_name.trim().is_empty() {
            return Err(Error::ConfigError(
                "postgres replication_slot_name must not be empty".into(),
            ));
        }
        if self.publication_name.trim().is_empty() {
            return Err(Error::ConfigError(
                "postgres publication_name must not be empty".into(),
            ));
        }
        if self.slot_state_sample_interval_ms == Some(0) {
            // Zero would put a catalogue query on every poll.
            return Err(Error::ConfigError(
                "postgres slot_state_sample_interval_ms must be greater than zero when set".into(),
            ));
        }
        if self.conn_timeout_secs == 0 {
            return Err(Error::ConfigError(
                "postgres conn_timeout_secs must be greater than zero".into(),
            ));
        }
        if self.conn_timeout_secs > MAX_CONN_TIMEOUT_SECS {
            return Err(Error::ConfigError(format!(
                "postgres conn_timeout_secs must be less than or equal to {MAX_CONN_TIMEOUT_SECS}"
            )));
        }
        if self.stream_poll_interval_ms == 0 {
            return Err(Error::ConfigError(
                "postgres stream_poll_interval_ms must be greater than zero".into(),
            ));
        }
        if self.stream_poll_interval_ms > MAX_STREAM_POLL_INTERVAL_MS {
            return Err(Error::ConfigError(format!(
                "postgres stream_poll_interval_ms must be less than or equal to {MAX_STREAM_POLL_INTERVAL_MS}"
            )));
        }
        if self.max_events_per_poll == 0 {
            return Err(Error::ConfigError(
                "postgres max_events_per_poll must be greater than zero".into(),
            ));
        }
        if self.transaction_buffer_bytes == 0 {
            return Err(Error::ConfigError(
                "postgres transaction_buffer_bytes must be greater than zero".into(),
            ));
        }
        if self.stream_buffer_memory_bytes == 0 {
            return Err(Error::ConfigError(
                "postgres stream_buffer_memory_bytes must be greater than zero".into(),
            ));
        }
        if self.max_events_per_poll > MAX_MAX_EVENTS_PER_POLL {
            return Err(Error::ConfigError(format!(
                "postgres max_events_per_poll must be less than or equal to {MAX_MAX_EVENTS_PER_POLL}"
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
                let _ = (ca_cert_path, client_cert_path, client_key_path);
                return Err(Error::ConfigError(
                    "postgres connector requires crate feature 'tls' for TLS transport".into(),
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
                        "postgres tls_ca_cert_path does not exist: {ca_path}"
                    )));
                }
                match (client_cert_path.as_deref(), client_key_path.as_deref()) {
                    (Some(_), None) => {
                        return Err(Error::ConfigError(
                            "postgres mTLS: client_cert_path requires client_key_path".into(),
                        ));
                    }
                    (None, Some(_)) => {
                        return Err(Error::ConfigError(
                            "postgres mTLS: client_key_path requires client_cert_path".into(),
                        ));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Whether TLS transport is requested by the config.
    pub fn tls_enabled(&self) -> bool {
        self.transport.is_tls()
    }

    pub(super) fn build_connect_config(&self) -> Result<PgConnectConfig> {
        let mut config = PgConnectConfig::new();
        config
            .host(&self.host)
            .port(self.port)
            .user(&self.user)
            .password(self.password.resolve()?)
            .dbname(&self.database)
            .options(session_options())
            .connect_timeout(Duration::from_secs(self.conn_timeout_secs));

        // `tokio-postgres` defaults to `SslMode::Prefer`, which **silently falls back to an
        // unencrypted connection** when the server refuses the SSL request. Left unset, a
        // connector configured for TLS would happily send credentials and change data in
        // the clear against a server with `ssl = off`, with no error and no warning — the
        // operator's only evidence would be a packet capture.
        //
        // `Require` makes the configuration mean what it says. It does not weaken anything:
        // certificate verification is still governed by the rustls config built from
        // `TransportConfig`, and this connector refuses to disable that (see the
        // `allow_invalid_certificates` error in `PostgresConnection::connect`). The
        // replication transport enforces the same rule in its own handshake, so the two
        // connections a stream opens cannot disagree about whether they are encrypted.
        config.ssl_mode(if self.transport.is_tls() {
            tokio_postgres::config::SslMode::Require
        } else {
            tokio_postgres::config::SslMode::Disable
        });

        Ok(config)
    }

    /// Verify that the target PostgreSQL instance is currently acting as a primary.
    ///
    /// Issues a single `SELECT pg_is_in_recovery()` query: if the function returns
    /// `false` the server is a primary and this method returns `Ok(true)`. If it
    /// returns `true` the server is a replica/standby and this method returns
    /// `Ok(false)`.
    ///
    /// CDC requires a writable primary for logical replication. Call this before
    /// creating or resuming a replication stream whenever topology changes are
    /// possible (e.g. after a failover).
    ///
    /// # Errors
    ///
    /// Returns [`Error::SourceError`] if the connection or query fails.
    pub async fn check_is_primary(&self) -> Result<bool> {
        query_is_primary(self).await
    }
}

/// Run `SELECT pg_is_in_recovery()` over a fresh short-lived connection.
async fn query_is_primary(config: &PostgresSourceConfig) -> Result<bool> {
    let (client, task) = open_client(config)
        .await
        .map_err(|error| Error::SourceError(format!("check_is_primary: {error}")))?;
    let result = client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .map_err(PgError::from)
        .map_err(|e| Error::SourceError(format!("check_is_primary: query failed: {e}")))
        .map(|row| !row.get::<_, bool>(0));
    task.abort();
    result
}

/// A SQL connection over the configured transport, not yet validated or registered.
///
/// The one place the transport is interpreted: the connection, the snapshot's anchor and
/// `check_is_primary` all open through here.
pub(super) async fn open_client(
    config: &PostgresSourceConfig,
) -> Result<(tokio_postgres::Client, tokio::task::JoinHandle<()>)> {
    match &config.transport {
        TransportConfig::Plaintext => {
            let connect_config = config.build_connect_config()?;
            let (client, connection) = connect_answering(&connect_config, tokio_postgres::NoTls)
                .await
                .map_err(|error| {
                    PgError::from(error).into_error("postgres plaintext connection failed")
                })?;
            Ok((client, tokio::spawn(super::run_connection_task(connection))))
        }
        TransportConfig::Tls {
            ca_cert_path,
            client_cert_path,
            client_key_path,
            allow_invalid_certificates,
            allow_invalid_hostnames,
        } => {
            // This connector always verifies the certificate; rejecting the insecure flags
            // beats an opaque verification failure for an operator who believes they are off.
            if *allow_invalid_certificates || *allow_invalid_hostnames {
                return Err(Error::ConfigError(
                    "postgres transport sets allow_invalid_certificates or \
                     allow_invalid_hostnames, but this connector always verifies the \
                     server certificate and cannot disable it. Rather than silently \
                     ignoring the setting and failing verification with an opaque error, \
                     it is rejected here. For a self-signed or private-CA server use \
                     TransportConfig::tls_with_ca_cert_path(Some(path)) and trust the CA \
                     explicitly; for a plaintext test setup use TransportConfig::Plaintext."
                        .into(),
                ));
            }
            #[cfg(not(feature = "tls"))]
            {
                let _ = (ca_cert_path, client_cert_path, client_key_path);
                return Err(Error::ConfigError(
                    "postgres connector requires crate feature 'tls' for TLS transport".into(),
                ));
            }

            #[cfg(feature = "tls")]
            {
                use tokio_postgres_rustls::MakeRustlsConnect;

                let tls_config = super::query::build_tls_client_config(
                    ca_cert_path.as_deref(),
                    client_cert_path.as_deref(),
                    client_key_path.as_deref(),
                )?;

                let tls_connector = MakeRustlsConnect::new(tls_config);
                let connect_config = config.build_connect_config()?;
                let (client, connection) = connect_answering(&connect_config, tls_connector)
                    .await
                    .map_err(|error| {
                        PgError::from(error).into_error("postgres tls connection failed")
                    })?;

                Ok((client, tokio::spawn(super::run_connection_task(connection))))
            }
        }
        #[cfg(feature = "tls")]
        TransportConfig::RustlsConfig { config: rustls_cfg } => {
            use tokio_postgres_rustls::MakeRustlsConnect;
            let tls_connector = MakeRustlsConnect::new((*rustls_cfg.0).clone());
            let connect_config = config.build_connect_config()?;
            let (client, connection) = connect_answering(&connect_config, tls_connector)
                .await
                .map_err(|error| {
                    PgError::from(error).into_error("postgres rustls connection failed")
                })?;
            Ok((client, tokio::spawn(super::run_connection_task(connection))))
        }
    }
}

/// Connect, and when the host resolves to several addresses, report the first server's answer.
///
/// `tokio-postgres` tries each address and returns the **last** error, so a password refused on
/// `127.0.0.1` is reported as a refused connection on `::1` wherever `localhost` resolves to both.
async fn connect_answering<T>(
    config: &PgConnectConfig,
    tls: T,
) -> std::result::Result<
    (
        tokio_postgres::Client,
        tokio_postgres::Connection<tokio_postgres::Socket, T::Stream>,
    ),
    tokio_postgres::Error,
>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone,
{
    let target = match (config.get_hosts(), config.get_ports()) {
        ([tokio_postgres::config::Host::Tcp(host)], [port]) => Some((host.clone(), *port)),
        _ => None,
    };
    let ips = match target {
        Some((host, port)) => tokio::net::lookup_host((host.as_str(), port))
            .await
            .map(|addrs| {
                let mut ips: Vec<std::net::IpAddr> = Vec::new();
                for addr in addrs {
                    if !ips.contains(&addr.ip()) {
                        ips.push(addr.ip());
                    }
                }
                ips
            })
            .unwrap_or_default(),
        None => Vec::new(),
    };
    if ips.len() < 2 {
        return config.connect(tls).await;
    }
    connect_each(config, &ips, tls).await
}

/// Try `ips` in order. A server error is an answer and ends the search; a connect failure moves
/// on, and the first one is reported if no address answers.
async fn connect_each<T>(
    config: &PgConnectConfig,
    ips: &[std::net::IpAddr],
    tls: T,
) -> std::result::Result<
    (
        tokio_postgres::Client,
        tokio_postgres::Connection<tokio_postgres::Socket, T::Stream>,
    ),
    tokio_postgres::Error,
>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone,
{
    let mut first_failure = None;
    for ip in ips {
        let mut attempt = config.clone();
        attempt.hostaddr(*ip);
        match attempt.connect(tls.clone()).await {
            Ok(connected) => return Ok(connected),
            Err(error) if error.as_db_error().is_some() => return Err(error),
            Err(error) => {
                first_failure.get_or_insert(error);
            }
        }
    }
    match first_failure {
        Some(error) => Err(error),
        None => config.connect(tls).await,
    }
}

#[cfg(test)]
mod connect_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server that refuses the password on the first address is the answer, even when a later
    /// address has no listener: the operator must hear `28P01`, not "connection refused".
    #[tokio::test]
    async fn a_server_refusal_on_one_address_is_reported_over_a_later_connect_failure() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut length = [0u8; 4];
            socket.read_exact(&mut length).await.unwrap();
            let mut startup = vec![0u8; u32::from_be_bytes(length) as usize - 4];
            socket.read_exact(&mut startup).await.unwrap();
            let mut body = Vec::new();
            for (field, value) in [
                (b'S', "FATAL"),
                (b'V', "FATAL"),
                (b'C', "28P01"),
                (b'M', "password authentication failed for user \"cdc\""),
            ] {
                body.push(field);
                body.extend_from_slice(value.as_bytes());
                body.push(0);
            }
            body.push(0);
            socket.write_all(b"E").await.unwrap();
            socket
                .write_all(&u32::try_from(body.len() + 4).unwrap().to_be_bytes())
                .await
                .unwrap();
            socket.write_all(&body).await.unwrap();
        });

        let mut config = PgConnectConfig::new();
        config
            .host("localhost")
            .port(port)
            .user("cdc")
            .password("wrong")
            .dbname("app")
            .ssl_mode(tokio_postgres::config::SslMode::Disable)
            .connect_timeout(Duration::from_secs(5));
        // Nothing listens on `::1` at this port, as on a host whose `localhost` is dual-stack.
        let ips = ["127.0.0.1".parse().unwrap(), "::1".parse().unwrap()];
        let error = connect_each(&config, &ips, tokio_postgres::NoTls)
            .await
            .err()
            .expect("the server refused the password");
        assert_eq!(
            error.code(),
            Some(&tokio_postgres::error::SqlState::INVALID_PASSWORD),
            "{error}"
        );
    }
}
