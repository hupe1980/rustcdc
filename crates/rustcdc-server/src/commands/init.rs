use std::{fs::File, io::Write};

use crate::{
    cli::{InitArgs, InitProfile},
    error::AppError,
};

const LOCAL_SCHEMA: &str = "rustcdc.schema.json";

pub async fn execute(args: InitArgs) -> Result<(), AppError> {
    if args.state_dir.to_str().is_none() {
        return Err(AppError::Other(
            "--state-dir must be valid UTF-8 for TOML".into(),
        ));
    }
    let Some(name) = args.output.file_name() else {
        return Err(AppError::Other("--output must name a file".into()));
    };
    if args.offline && name.eq_ignore_ascii_case(LOCAL_SCHEMA) {
        return Err(AppError::Other(format!(
            "choose an --output distinct from {LOCAL_SCHEMA}"
        )));
    }
    let replace = args.output.is_file();
    if args.output.is_symlink() || args.output.is_dir() {
        return Err(AppError::Other(format!(
            "expected a regular file at {}",
            args.output.display()
        )));
    }
    if replace && !args.force {
        return Err(AppError::Other(format!(
            "config file already exists at {}. Re-run with --force to replace it.",
            args.output.display()
        )));
    }

    if let Some(parent) = args.output.parent()
        && !parent.as_os_str().is_empty()
    {
        create_dir(parent)?;
    }
    // The generated configuration names files inside it, which `validate-config` checks.
    create_dir(&args.state_dir)?;

    let template = render_template(&args);
    if args.offline {
        let path = args.output.with_file_name(LOCAL_SCHEMA);
        // --force applies exclusively to the requested config, never to its sibling.
        let mut schema = File::create_new(&path).map_err(|e| {
            AppError::Other(format!(
                "cannot create {}: {e}. Choose a fresh directory or use config-schema to refresh it",
                path.display()
            ))
        })?;
        schema.write_all(super::CONFIG_SCHEMA)?;
    }
    let output = if replace {
        File::create(&args.output)
    } else {
        File::create_new(&args.output)
    };
    output
        .and_then(|mut file| file.write_all(template.as_bytes()))
        .map_err(|e| AppError::Other(format!("cannot write {}: {e}", args.output.display())))?;

    let config = args.output.display();
    let (kind, steps) = match &args.profile {
        InitProfile::Dev => (
            "development configuration (plaintext, admin API on loopback without tokens)",
            "1. In [source.postgres], set the host, user and database; export POSTGRES_PASSWORD.\n\
             2. Create the publication: CREATE PUBLICATION cdc_pub FOR ALL TABLES;",
        ),
        InitProfile::Prod => (
            "production configuration (TLS to the source, mTLS and tokens on the admin API)",
            "1. In [source.postgres], set the host, user and database; export POSTGRES_PASSWORD.\n   \
             Create the publication cdc_pub and the replication slot cdc_slot.\n\
             2. Put the admin certificate, key and client CA where [admin.tls] names them; export\n   \
             RUSTCDC_ADMIN_READ_TOKEN and RUSTCDC_ADMIN_WRITE_TOKEN. Set [sink].",
        ),
    };
    // `cdc.toml` in the current directory needs no naming.
    let named = if args.output == std::path::Path::new("cdc.toml") {
        String::new()
    } else {
        format!(" --config-file {config}")
    };
    println!(
        "Wrote {config}: a {kind}.\n\n\
         {steps}\n\
         3. Check it: rustcdc{named} validate-config\n\
         4. Check the database: rustcdc{named} doctor pipeline\n\
         5. Start it: rustcdc{named} run"
    );

    Ok(())
}

fn create_dir(path: &std::path::Path) -> Result<(), AppError> {
    std::fs::create_dir_all(path).map_err(|e| {
        AppError::Other(format!(
            "cannot create the directory {}: {e}. Create it with write permission for this user, \
             or choose another with --state-dir or --output",
            path.display()
        ))
    })
}

fn render_template(args: &InitArgs) -> String {
    let body = match &args.profile {
        InitProfile::Dev => render_dev_template(args),
        InitProfile::Prod => render_prod_template(args),
    };
    if args.offline {
        return format!("#:schema ./{LOCAL_SCHEMA}\n{body}");
    }
    format!(
        "#:schema https://raw.githubusercontent.com/hupe1980/rustcdc/v{}/crates/rustcdc-server/schema/config.json\n{body}",
        env!("CARGO_PKG_VERSION")
    )
}

fn render_dev_template(args: &InitArgs) -> String {
    format!(
        r#"api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "POSTGRES_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
# Dev convenience: create the replication slot on first connect. Keep false in
# production — a missing slot there means data loss, and silently recreating it
# would resume from "now" and skip everything in between.
create_replication_slot_if_missing = true
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = {state_dir}

[runtime]
max_buffer_size = 1000
max_poll_wait_ms = 100
max_event_bytes = 1048576
sink_flush_interval_events = 100
transform_error_policy = "halt"
post_commit_source_confirm_policy = "fail_fast"

[runtime.source_connection_retry]
enabled = true
max_retries = 5
initial_delay_ms = 300
max_delay_ms = 10000

[admin]
bind = {admin_bind}
probe_auth_mode = "allow_unauthenticated_loopback"

[observability]
service_name = "cdc-server-dev"
"#,
        state_dir = toml::Value::String(args.state_dir.display().to_string()),
        admin_bind = toml::Value::String(args.admin_bind.clone())
    )
}

fn render_prod_template(args: &InitArgs) -> String {
    format!(
        r#"api_version = "v1"

[source.postgres]
host = "db.internal.example"
port = 5432
user = "cdc_user"
password = {{ env = "POSTGRES_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
# Production posture: the slot is provisioned out of band. A slot that vanishes
# mid-life is a data-loss event; recreating it silently would skip every change
# since the last confirmed LSN, which looks exactly like healthy operation.
create_replication_slot_if_missing = false
# PostgreSQL 17+: create failover-enabled slots (synchronized to standbys) so
# capture survives primary promotion. Requires cluster-side sync configuration;
# see the rustcdc PostgresSourceConfig::failover_slot docs.
failover_slot = false
conn_timeout_secs = 10
# `START_REPLICATION ... LOGICAL` over the streaming replication protocol — the
# server pushes WAL as it is written. Needs the REPLICATION role attribute, as
# "sql_peek" does, and a direct connection. Switch to "sql_peek" only behind a
# pooler; it re-decodes from the slot's restart_lsn on every poll.
wal_transport = "streaming_replication"
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

# mode = "tls" now *requires* TLS: a server with `ssl = off` fails the connection
# rather than silently downgrading it to plaintext.
[source.postgres.transport]
mode = "tls"

# Declared with no tables: nothing is backfilled at startup, but the
# incremental-snapshot driver is installed, which is what makes
# `POST /signals` with action_type = "execute_snapshot" work against a running
# pipeline. Remove this section if on-demand snapshots are not wanted.
[incremental_snapshot]
tables = []

[sink]
type = "stdout"

[state]
dir = {state_dir}

[runtime]
max_buffer_size = 1000
max_poll_wait_ms = 100
max_event_bytes = 1048576
sink_flush_interval_events = 100
transform_error_policy = "halt"
post_commit_source_confirm_policy = "fail_fast"

[runtime.source_connection_retry]
enabled = true
max_retries = 5
initial_delay_ms = 300
max_delay_ms = 10000

[admin]
bind = {admin_bind}
read_token = {{ env = "RUSTCDC_ADMIN_READ_TOKEN" }}
write_token = {{ env = "RUSTCDC_ADMIN_WRITE_TOKEN" }}
# Every step of every signal, as JSON lines. [admin.notification_kafka] writes the same
# to a topic.
notification_log_file = {notification_log_file}

[admin.tls]
cert_file = "/etc/cdc/admin/tls.crt"
key_file = "/etc/cdc/admin/tls.key"
# Clients must present a certificate signed by this CA.
client_ca_file = "/etc/cdc/admin/clients-ca.crt"

[observability]
service_name = "cdc-server"
"#,
        state_dir = toml::Value::String(args.state_dir.display().to_string()),
        notification_log_file = toml::Value::String(
            args.state_dir
                .join("admin-notifications.jsonl")
                .display()
                .to_string()
        ),
        admin_bind = toml::Value::String(args.admin_bind.clone())
    )
}

#[cfg(test)]
mod tests {
    use super::render_template;
    use crate::cli::{InitArgs, InitProfile};
    use std::path::PathBuf;

    fn args_for(profile: InitProfile) -> InitArgs {
        InitArgs {
            output: PathBuf::from("cdc.toml"),
            force: false,
            offline: false,
            profile,
            state_dir: PathBuf::from("/var/lib/rustcdc/state"),
            admin_bind: "127.0.0.1:8080".to_string(),
        }
    }

    #[test]
    fn dev_template_validates_local_bootstrap_expectations() {
        let rendered = render_template(&args_for(InitProfile::Dev));
        assert!(rendered.contains("host = \"localhost\""));
        assert!(rendered.contains("mode = \"plaintext\""));
        assert!(!rendered.contains("[admin.tls]"));
        assert!(!rendered.contains("read_token = { env = \"RUSTCDC_ADMIN_READ_TOKEN\" }"));
    }

    #[test]
    fn prod_template_enables_tls_and_admin_auth() {
        let rendered = render_template(&args_for(InitProfile::Prod));
        assert!(rendered.contains("mode = \"tls\""));
        assert!(rendered.contains("read_token = { env = \"RUSTCDC_ADMIN_READ_TOKEN\" }"));
        assert!(rendered.contains("[admin.tls]"));
    }

    /// `validate-config` is the first step `init` prints. The admin TLS files are the operator's
    /// to supply; the test puts empty ones there.
    #[test]
    fn both_templates_load_through_the_real_loader() {
        for profile in [InitProfile::Dev, InitProfile::Prod] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut args = args_for(profile);
            args.state_dir = dir.path().join("state");
            std::fs::create_dir_all(&args.state_dir).expect("state dir");

            let path = dir.path().join("cdc.toml");
            std::fs::write(
                &path,
                with_test_secret(&with_provisioned_admin_tls(
                    &render_template(&args),
                    dir.path(),
                )),
            )
            .expect("write template");

            crate::config::load(&path)
                .unwrap_or_else(|e| panic!("the starter template must load: {e}"));
        }
    }

    /// The prod template ships on-demand snapshots switched on.
    ///
    /// A declared-but-empty `[incremental_snapshot]` backfills nothing at startup and is
    /// the only way `execute_snapshot` is reachable later — an operator who needs to
    /// backfill a newly published table should not have to restart the pipeline to earn
    /// the capability.
    #[test]
    fn the_prod_template_enables_on_demand_snapshots() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut args = args_for(InitProfile::Prod);
        args.state_dir = dir.path().join("state");
        std::fs::create_dir_all(&args.state_dir).expect("state dir");

        let path = dir.path().join("cdc.toml");
        std::fs::write(
            &path,
            with_test_secret(&with_provisioned_admin_tls(
                &render_template(&args),
                dir.path(),
            )),
        )
        .expect("write template");

        let config = crate::config::load(&path).expect("prod template loads");
        let incremental = config
            .incremental_snapshot
            .expect("the section must be declared so execute_snapshot is reachable");
        assert!(
            !incremental.backfills_at_startup(),
            "the template must not silently backfill tables nobody listed"
        );
    }

    /// The prod template defers its password to `POSTGRES_PASSWORD`, which no test
    /// exports: point it at the fixture `.cargo/config.toml` sets for every test instead.
    fn with_test_secret(rendered: &str) -> String {
        rendered.replace("POSTGRES_PASSWORD", "CDC_TEST_SOURCE_PASSWORD")
    }

    /// Stand in for the operator's step 2: point `[admin.tls]` at files that exist.
    ///
    /// The loader only checks that they are files at load time — the certificate itself is
    /// parsed when the listener starts — so empty placeholders are enough to get past the
    /// one prerequisite the template cannot satisfy on its own.
    fn with_provisioned_admin_tls(rendered: &str, dir: &std::path::Path) -> String {
        let mut out = rendered.to_string();
        for name in ["tls.crt", "tls.key", "clients-ca.crt"] {
            let path = dir.join(name);
            std::fs::write(&path, b"").expect("placeholder admin TLS file");
            out = out.replace(
                &format!("/etc/cdc/admin/{name}"),
                &path.display().to_string(),
            );
        }
        out
    }
}
