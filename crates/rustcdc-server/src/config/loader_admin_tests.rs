//! Loader tests for the **admin** surface: listener TLS, tokens, audit, notification and
//! signal channels, rate limits and trusted proxies. Each runs the real `load()`.

use std::path::Path;

use super::load;
use crate::config::AppConfig;

/// Load a configuration whose `[admin]` table is `admin`.
fn load_admin(dir: &Path, admin: &str) -> Result<AppConfig, String> {
    let path = dir.join("cdc.toml");
    let document = format!(
        r#"
api_version = "v1"

[source.postgres]
host = "localhost"
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "{}"

[admin]
{admin}
"#,
        dir.join("state").display()
    );
    std::fs::write(&path, document).expect("write config");
    load(&path).map_err(|error| error.to_string())
}

/// Paths in the documents below are relative to this directory.
fn directory() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    for file in ["cert.pem", "key.pem", "ca.pem", "empty.token"] {
        std::fs::write(dir.path().join(file), "").expect("write file");
    }
    dir
}

const TOKENS: &str = r#"
read_token = { env = "RUSTCDC_ADMIN_READ_TOKEN" }
write_token = { env = "RUSTCDC_ADMIN_WRITE_TOKEN" }
"#;

fn tls(dir: &Path, client_ca: Option<&str>) -> String {
    let file = |name: &str| dir.join(name).display().to_string();
    let client_ca = client_ca
        .map(|name| format!("client_ca_file = \"{}\"\n", file(name)))
        .unwrap_or_default();
    format!(
        "[admin.tls]\ncert_file = \"{}\"\nkey_file = \"{}\"\n{client_ca}",
        file("cert.pem"),
        file("key.pem")
    )
}

#[test]
fn an_unusable_admin_table_is_refused_by_the_name_of_its_setting() {
    let dir = directory();
    let at = |name: &str| dir.path().join(name).display().to_string();
    let kafka = |table: &str, extra: &str| {
        format!("[admin.{table}]\nbrokers = \"\"\ntopic = \"t\"\n{extra}")
    };
    let read_only = "read_token = { env = \"RUSTCDC_ADMIN_READ_TOKEN\" }\n";
    for (admin, expected) in [
        // Beyond this host the listener needs both tokens and TLS.
        (
            format!("bind = \"0.0.0.0:8080\"\n{TOKENS}"),
            "admin.tls is required",
        ),
        (
            format!(
                "bind = \"0.0.0.0:8080\"\n{read_only}{}",
                tls(dir.path(), None)
            ),
            "admin.write_token is required",
        ),
        (
            format!("bind = \"0.0.0.0:8080\"\n{}", tls(dir.path(), None)),
            "admin.read_token is required",
        ),
        (
            format!(
                "bind = \"0.0.0.0:8080\"\nprobe_auth_mode = \"allow_unauthenticated_loopback\"\n{TOKENS}{}",
                tls(dir.path(), None)
            ),
            "requires loopback admin.bind",
        ),
        (
            tls(dir.path(), Some("no-such-ca.pem")),
            "admin.tls.client_ca_file does not exist",
        ),
        // Deleted: `client_ca_file` alone turns client certificates on.
        (
            format!("{}require_client_cert = true\n", tls(dir.path(), None)),
            "require_client_cert",
        ),
        (
            format!("read_token = {{ file = \"{}\" }}", at("empty.token")),
            "admin.read_token",
        ),
        (
            "audit_log_file = \"\"".to_string(),
            "admin.audit_log_file must not be empty",
        ),
        (
            format!("audit_log_file = \"{}\"", at("missing/audit.jsonl")),
            "missing does not exist",
        ),
        (
            "notification_log_file = \"\"".to_string(),
            "admin.notification_log_file must not be empty",
        ),
        (
            format!("notification_log_file = \"{}\"", at("missing/n.jsonl")),
            "missing does not exist",
        ),
        (
            kafka("notification_kafka", ""),
            "admin.notification_kafka.brokers must not be empty",
        ),
        (
            kafka("signal_ingress_kafka", "group_id = \"g\"\n"),
            "admin.signal_ingress_kafka.brokers must not be empty",
        ),
        ("rate_limit_rps = 0".to_string(), "admin.rate_limit_rps"),
        (
            "rate_limit_rps = 10\nrate_limit_burst = 5".to_string(),
            "admin.rate_limit_burst must be >= admin.rate_limit_rps",
        ),
        (
            "trusted_proxy_ips = [\"not-an-ip\"]".to_string(),
            "admin.trusted_proxy_ips",
        ),
    ] {
        let error = load_admin(dir.path(), &admin).expect_err(&admin);
        assert!(error.contains(expected), "{admin}\n=> {error}");
    }
}

#[test]
fn a_usable_admin_table_is_accepted() {
    let dir = directory();
    let at = |name: &str| dir.path().join(name).display().to_string();
    for admin in [
        String::new(),
        // A write token needs no notification channel: the audit trail records the signals.
        TOKENS.to_string(),
        format!("bind = \"0.0.0.0:8080\"\n{TOKENS}{}", tls(dir.path(), None)),
        tls(dir.path(), Some("ca.pem")),
        "probe_auth_mode = \"allow_unauthenticated_loopback\"".to_string(),
        format!(
            "audit_log_file = \"{}\"\nnotification_log_file = \"{}\"",
            at("audit.jsonl"),
            at("notifications.jsonl")
        ),
        "[admin.notification_kafka]\nbrokers = \"localhost:9092\"\ntopic = \"t\"".to_string(),
        "[admin.signal_ingress_kafka]\nbrokers = \"localhost:9092\"\ntopic = \"t\"\ngroup_id = \"g\""
            .to_string(),
    ] {
        load_admin(dir.path(), &admin).unwrap_or_else(|error| panic!("{admin}\n=> {error}"));
    }
}
