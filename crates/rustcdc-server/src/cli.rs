use clap::{Args, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Clone, Debug, ValueEnum)]
pub enum InitProfile {
    Dev,
    Prod,
}

/// Change-data-capture server powered by rustcdc.
#[derive(Debug, Parser)]
#[command(name = "rustcdc", author, about, long_about = None, disable_version_flag = true)]
pub struct Cli {
    /// Print version information and exit.
    #[arg(short = 'V', long)]
    pub version: bool,

    /// Path to the TOML configuration file. Default: `cdc.toml` in the current directory.
    #[arg(short = 'c', long, global = true, value_name = "FILE")]
    pub config_file: Option<PathBuf>,

    /// Log level: trace, debug, info (default), warn, error or off. Per module as in
    /// `info,rustcdc::source=debug`. Logs go to standard error.
    #[arg(long, env = "RUSTCDC_LOG_LEVEL", global = true, value_name = "LEVEL")]
    pub log_level: Option<String>,

    /// Log format.
    #[arg(
        long,
        env = "RUSTCDC_LOG_FORMAT",
        global = true,
        value_enum,
        default_value = "text",
        value_name = "FORMAT"
    )]
    pub log_format: LogFormat,

    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    Text,
    Json,
}

impl Cli {
    /// The configuration file this command reads: the one named, else `cdc.toml` in the
    /// current directory, which is where `init` writes it.
    ///
    /// `replay` and `migrate-state` also run without a configuration, so they use only one
    /// that was named.
    pub fn resolve_config_file(&self) -> Option<PathBuf> {
        if self.config_file.is_some() {
            return self.config_file.clone();
        }
        let needs_config = matches!(
            self.command,
            Some(
                Command::Run(_)
                    | Command::ValidateConfig(_)
                    | Command::Test(_)
                    | Command::Doctor { .. }
                    | Command::DryRun(_)
                    | Command::InitState(_)
                    | Command::InspectCheckpoint(_)
            )
        );
        let default = PathBuf::from("cdc.toml");
        (needs_config && default.is_file()).then_some(default)
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Create a starter configuration file.
    Init(InitArgs),

    /// Print the v1 JSON Schema for editors without loading configuration.
    ConfigSchema,

    /// Start the CDC capture pipeline and forward events to the configured sink.
    Run(RunArgs),

    /// Load, parse, and validate the configuration file without starting the pipeline.
    ValidateConfig(ValidateConfigArgs),

    /// Run example events through the configured transforms and routes, offline.
    ///
    /// Reads the config file and the test file, and nothing else: no secret is resolved, no
    /// connection opened, nothing written. Exits 0 when every test passes, 1 on a mismatch,
    /// 2 when a file cannot be used, 3 when the configuration needs a WebAssembly module.
    Test(TestArgs),

    /// Check a prerequisite without starting capture or changing state.
    Doctor {
        #[command(subcommand)]
        check: DoctorCheck,
    },

    /// Query the status of a running CDC instance via its admin API.
    Status(StatusArgs),

    /// Execute a dry-run of the pipeline using `RuntimeSourceConfig::Disabled`.
    ///
    /// Useful for validating sink connectivity and event formatting without an
    /// active database connection.
    DryRun(DryRunArgs),

    /// Inspect local state or read a PostgreSQL or Redis checkpoint without acquiring it.
    InspectCheckpoint(InspectCheckpointArgs),

    /// Replay events from a stored event file against the configured sink.
    Replay(ReplayArgs),

    /// Copy the checkpoint and schema history from Kafka, PostgreSQL or Redis into local files.
    MigrateState(MigrateStateArgs),

    /// Initialize durable state artifacts for a configured backend.
    InitState(InitStateArgs),

    /// Snapshot tables on a running instance, without restarting it.
    Snapshot(SnapshotArgs),

    /// Generate a correctly-encoded Standard Webhooks signing key for the HTTP sink.
    WebhookKeygen(WebhookKeygenArgs),
}

// ── Snapshot ─────────────────────────────────────────────────────────────────

/// Backfill tables on a **running** pipeline through the admin API.
///
/// Presents the write token: `--admin-write-token-file`, else `RUSTCDC_ADMIN_WRITE_TOKEN`.
#[derive(Debug, Parser)]
pub struct SnapshotArgs {
    /// Fully-qualified `schema.table` names to snapshot. Repeatable.
    #[arg(required = true, value_name = "SCHEMA.TABLE")]
    pub tables: Vec<String>,

    /// Admin API base URL of the running instance.
    #[arg(
        long,
        env = "RUSTCDC_ADMIN_URL",
        default_value = "http://127.0.0.1:8080",
        value_name = "URL"
    )]
    pub admin_url: String,

    /// Correlate this request with an existing incident or change id.
    #[arg(long, value_name = "ID")]
    pub signal_id: Option<String>,

    /// Free-text note recorded in the audit trail alongside the request.
    #[arg(long, value_name = "TEXT")]
    pub message: Option<String>,

    #[command(flatten)]
    pub admin_tls: AdminTlsClientArgs,

    #[command(flatten)]
    pub admin_auth: AdminAuthClientArgs,
}

// ── Webhook keygen ───────────────────────────────────────────────────────────

/// Arguments for `webhook-keygen`.
///
/// The command exists because the *encoding* is what people get wrong, and every way of
/// getting it wrong fails late: `openssl genpkey` emits PEM, most libraries export the
/// 64-byte expanded ed25519 keypair rather than the 32-byte seed, and
/// `head -c 32 /dev/urandom | base64` yields a secret with no prefix — which is accepted,
/// so the mistake stays invisible until a receiver cannot verify.
#[derive(Debug, Parser)]
pub struct WebhookKeygenArgs {
    /// Signature scheme the key is for.
    ///
    /// `ed25519` by default, matching the specification's recommendation and this sink's:
    /// the receiver holds only the public half, so a compromised receiver cannot forge
    /// events back at you.
    #[arg(long, value_enum, default_value = "ed25519")]
    pub scheme: WebhookKeygenScheme,
}

/// CLI spelling of [`crate::webhook::WebhookSignatureScheme`].
///
/// Separate from the config enum because that one derives `serde` and this one derives
/// clap's `ValueEnum`; putting both on one type would couple the config file's spelling to
/// the command line's for no benefit.
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum WebhookKeygenScheme {
    Ed25519,
    HmacSha256,
}

impl From<WebhookKeygenScheme> for crate::webhook::WebhookSignatureScheme {
    fn from(value: WebhookKeygenScheme) -> Self {
        match value {
            WebhookKeygenScheme::Ed25519 => Self::Ed25519,
            WebhookKeygenScheme::HmacSha256 => Self::HmacSha256,
        }
    }
}

// ── Init ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct InitArgs {
    /// Create rustcdc.schema.json beside the config for offline editors. Never overwrites it.
    #[arg(long)]
    pub offline: bool,

    /// Output config file path to create.
    #[arg(long, default_value = "cdc.toml", value_name = "FILE")]
    pub output: PathBuf,

    /// Replace an existing config file at --output.
    #[arg(long)]
    pub force: bool,

    /// Configuration hardening profile. Defaults to dev.
    #[arg(long, default_value = "dev", value_enum, value_name = "PROFILE")]
    pub profile: InitProfile,

    /// State directory in generated config.
    #[arg(long, default_value = "./state", value_name = "DIR")]
    pub state_dir: PathBuf,

    /// Admin API bind address in generated config.
    #[arg(long, default_value = "127.0.0.1:8080", value_name = "ADDR")]
    pub admin_bind: String,
}

// ── Run ──────────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct RunArgs {
    /// Override the state directory (default: value from config).
    #[arg(long, env = "RUSTCDC_STATE_DIR", value_name = "DIR")]
    pub state_dir: Option<PathBuf>,

    /// Tables to include in the initial snapshot, e.g. `public.orders`.
    /// Repeat to replace snapshot_tables. Conflicts with [incremental_snapshot].
    #[arg(long = "snapshot-table", value_name = "SCHEMA.TABLE")]
    pub snapshot_tables: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub enum DoctorCheck {
    /// Inspect source prerequisites, Kafka topics, JSONL paths and configured remote offsets without capture.
    Pipeline {
        /// Emit an ordered array of findings.
        #[arg(long)]
        json: bool,
    },
    /// Check PostgreSQL or Redis checkpoint availability without acquiring a lease.
    State {
        /// Emit a single JSON report with a stable code and status.
        #[arg(long)]
        json: bool,
    },
}

// ── ValidateConfig ────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct ValidateConfigArgs {
    /// Emit the parsed (redacted) configuration as JSON.
    #[arg(long)]
    pub print_json: bool,
}

// ── Test ──────────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct TestArgs {
    /// Example events and what should arrive where, as TOML or JSON.
    #[arg(value_name = "FILE")]
    pub tests: PathBuf,

    /// Emit the report as JSON.
    #[arg(long)]
    pub json: bool,
}

// ── Status ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Args, Default)]
pub struct AdminTlsClientArgs {
    /// Optional custom CA bundle (PEM) for admin API TLS verification.
    #[arg(long, value_name = "FILE")]
    pub admin_ca_file: Option<PathBuf>,

    /// Optional client certificate (PEM) for admin API mTLS.
    #[arg(long, value_name = "FILE")]
    pub admin_client_cert_file: Option<PathBuf>,

    /// Optional client private key (PEM) for admin API mTLS.
    #[arg(long, value_name = "FILE")]
    pub admin_client_key_file: Option<PathBuf>,
}

/// Where the admin client finds its bearer tokens.
///
/// A token is never a command-line value, where `ps` and shell history would show it. Each
/// is read from its file when given, else from the variable the server's generated config
/// reads too, so on the server's own host no flag is needed.
#[derive(Debug, Clone, Args, Default)]
pub struct AdminAuthClientArgs {
    /// File holding the read token. Default: the `RUSTCDC_ADMIN_READ_TOKEN` variable.
    #[arg(long, value_name = "FILE")]
    pub admin_read_token_file: Option<PathBuf>,

    /// File holding the write token. Default: the `RUSTCDC_ADMIN_WRITE_TOKEN` variable.
    #[arg(long, value_name = "FILE")]
    pub admin_write_token_file: Option<PathBuf>,
}

#[derive(Debug, Parser)]
pub struct StatusArgs {
    /// Admin API base URL of the running instance.
    #[arg(
        long,
        env = "RUSTCDC_ADMIN_URL",
        default_value = "http://127.0.0.1:8080",
        value_name = "URL"
    )]
    pub admin_url: String,

    /// Return exit code 1 if the instance is not in `Running` state.
    #[arg(long)]
    pub require_running: bool,

    #[command(flatten)]
    pub admin_tls: AdminTlsClientArgs,

    #[command(flatten)]
    pub admin_auth: AdminAuthClientArgs,
}

// ── DryRun ────────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct DryRunArgs {
    /// Number of synthetic events to emit (default: 10).
    #[arg(long, default_value_t = 10, value_name = "N")]
    pub event_count: usize,
}

// ── InspectCheckpoint ─────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct InspectCheckpointArgs {
    /// State directory to inspect.  Defaults to the config-file value.
    #[arg(long, env = "RUSTCDC_STATE_DIR", value_name = "DIR")]
    pub state_dir: Option<PathBuf>,

    /// Also print the full schema history.
    #[arg(long)]
    pub schema_history: bool,
}

// ── Replay ────────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct ReplayArgs {
    /// JSONL file of events to deliver as recorded: a `file_jsonl` sink's output, or a
    /// DLQ's `event` fields. The configuration's transforms are not applied again.
    #[arg(value_name = "FILE")]
    pub event_file: PathBuf,

    /// Write to standard output instead of the configuration's `[sink]`.
    #[arg(long)]
    pub stdout: bool,

    /// Stop after replaying this many events (default: replay all).
    #[arg(long, value_name = "N")]
    pub limit: Option<usize>,

    /// Reject replay files larger than this many bytes.
    #[arg(long, value_name = "BYTES")]
    pub max_file_bytes: Option<u64>,

    /// Reject any replay line larger than this many bytes.
    #[arg(long, default_value_t = 1_048_576, value_name = "BYTES")]
    pub max_line_bytes: usize,

    /// Skip events before this PostgreSQL position (e.g. `A/1B2C3D4E`).
    ///
    /// For a sink that already has the events up to it. Refused for a file with an event whose
    /// offset is not such a position: a snapshot row, or another source's.
    #[arg(long, value_name = "OFFSET")]
    pub skip_before_offset: Option<String>,
}

// ── MigrateState ─────────────────────────────────────────────────────────────

/// The source is `[state]` of the configuration file the pipeline runs with. Stop the
/// pipeline first: a position read while it runs is out of date when the copy is used.
#[derive(Debug, Parser)]
pub struct MigrateStateArgs {
    /// State directory to write into.
    #[arg(long, value_name = "DIR")]
    pub target_dir: PathBuf,

    /// Replace the state the target directory holds.
    #[arg(long)]
    pub overwrite: bool,
}

// ── InitState ────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
pub struct InitStateArgs {
    /// Replace Kafka bootstrap artifacts. PostgreSQL and Redis reject this option.
    #[arg(long)]
    pub force: bool,
}
