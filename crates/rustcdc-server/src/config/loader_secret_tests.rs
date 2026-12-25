//! Loader tests for secret references: every secret is `{ env = "VAR" }` or
//! `{ file = "path" }`, through the real `load()`.

use std::path::{Path, PathBuf};

use super::load;

const AUDIT_KEY: &str = "0000000000000000000000000000000000000000000000000000000000000001";
const AUDIT_SALT: &str = "000102030405060708090a0b0c0d0e0f";

/// A config whose source password is `source_password`, with `rest` appended.
fn fixture(dir: &Path, source_password: &str, rest: &str) -> PathBuf {
    let path = dir.join("cdc.toml");
    std::fs::write(
        &path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {source_password}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

{rest}

[state]
dir = "{state}"
"#,
            state = dir.join("state").display(),
        ),
    )
    .expect("config");
    path
}

const PASSWORD: &str = r#"{ env = "CDC_TEST_SOURCE_PASSWORD" }"#;

const HTTP_SINK: &str = "[sink]\ntype = \"http\"\nurl = \"http://127.0.0.1:8080/events\"\n";

fn registry_sink(registry: &str) -> String {
    format!(
        "[sink]\ntype = \"kafka\"\nbrokers = \"localhost:9092\"\ntopic = \"cdc.orders\"\n\n\
         [sink.codec]\ntype = \"protobuf_confluent\"\n\n\
         [sink.codec.registry]\nurl = \"https://registry.example.com\"\n{registry}"
    )
}

/// One secret-typed field: the key the error must name, the document with `SECRET` where
/// its value goes, and a value it accepts.
struct Row {
    key: &'static str,
    document: String,
    value: &'static str,
}

fn rows() -> Vec<Row> {
    let row = |key, document: String, value| Row {
        key,
        document,
        value,
    };
    let admin = |body: &str| format!("{HTTP_SINK}\n[admin]\n{body}");
    vec![
        row(
            "source.password",
            "@SOURCE".to_string(),
            "v4lue-pg-password",
        ),
        row(
            "sink.bearer_token",
            format!("{HTTP_SINK}bearer_token = SECRET\n"),
            "v4lue-bearer",
        ),
        row(
            "sink.security.sasl.password",
            "[sink]\ntype = \"kafka\"\nbrokers = \"broker:9093\"\ntopic = \"t\"\n\n\
             [sink.security]\nprotocol = \"sasl_ssl\"\n\n\
             [sink.security.sasl]\nmechanism = \"plain\"\nusername = \"key\"\npassword = SECRET\n"
                .to_string(),
            "v4lue-api-secret",
        ),
        row(
            "sink.codec.registry.password",
            registry_sink("username = \"svc\"\npassword = SECRET\n"),
            "v4lue-registry-password",
        ),
        row(
            "sink.codec.registry.token",
            registry_sink("token = SECRET\n"),
            "v4lue-registry-token",
        ),
        row(
            "sink.codec.registry.oidc.client_secret",
            registry_sink(
                "\n[sink.codec.registry.oidc]\ntoken_endpoint = \"https://idp.example.com/token\"\n\
                 client_id = \"rustcdc\"\nclient_secret = SECRET\n",
            ),
            "v4lue-client-secret",
        ),
        row(
            "admin.read_token",
            admin("read_token = SECRET\n"),
            "v4lue-read-token",
        ),
        row(
            "admin.write_token",
            admin("write_token = SECRET\nnotification_log_file = \"notifications.jsonl\"\n"),
            "v4lue-write-token",
        ),
        row(
            "admin.audit_signing_key",
            admin("audit_signing_key = SECRET\n"),
            AUDIT_KEY,
        ),
        row(
            "admin.audit_ip_salt",
            admin("audit_ip_salt = SECRET\n"),
            AUDIT_SALT,
        ),
        row(
            "sink.auth.private_key",
            "[sink]\ntype = \"snowflake\"\n\
             account_url = \"https://myorg-myaccount.snowflakecomputing.com\"\n\
             account = \"MYORG-MYACCOUNT\"\nuser = \"CDC_SVC\"\ndatabase = \"CDC\"\n\
             schema = \"PUBLIC\"\npipe = \"EVENTS_PIPE\"\ncommit_timeout_ms = 30000\n\n\
             [sink.auth]\ntype = \"key_pair\"\nprivate_key = SECRET\n"
                .to_string(),
            include_str!("../../tests/fixtures/snowflake_test_key.pem"),
        ),
        row(
            "sink.auth.client_secret",
            "[sink]\ntype = \"zerobus\"\n\
             endpoint = \"https://1234.zerobus.us-west-2.cloud.databricks.com\"\n\
             unity_catalog_url = \"https://dbc-1234.cloud.databricks.com\"\n\
             table = \"main.cdc.orders\"\n\n\
             [sink.auth]\ntype = \"oauth\"\nclient_id = \"sp\"\nclient_secret = SECRET\n"
                .to_string(),
            "v4lue-zerobus-secret",
        ),
        row(
            "state.backend.redis.password",
            format!(
                "{HTTP_SINK}\n[state.backend.redis]\nurl = \"rediss://cache:6379\"\n\
                 password = SECRET\n"
            ),
            "v4lue-redis-password",
        ),
        row(
            "lineage.api_key",
            format!(
                "{HTTP_SINK}\n[lineage]\njob = \"j\"\nurl = \"https://lineage.example.com\"\n\
                 api_key = SECRET\n"
            ),
            "v4lue-lineage-key",
        ),
    ]
}

fn write_row(dir: &Path, row: &Row, value: &str) -> PathBuf {
    let (source, rest) = if row.document == "@SOURCE" {
        (value.to_string(), HTTP_SINK.to_string())
    } else {
        (PASSWORD.to_string(), row.document.replace("SECRET", value))
    };
    fixture(dir, &source, &rest)
}

/// The rule is derived from the parsed types, so this table is a sample of it: one field per
/// secret-bearing block.
#[test]
fn every_secret_field_refuses_a_literal_and_loads_from_a_file() {
    for row in rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        // A TOML literal string, so a multi-line PEM can be pasted in as one.
        let literal = format!("'''{}'''", row.value);
        let error = load(&write_row(dir.path(), &row, &literal))
            .expect_err(row.key)
            .to_string();
        assert!(
            error.contains(&format!("{} is a secret", row.key)),
            "{}: {error}",
            row.key
        );
        assert!(!error.contains(row.value), "{}: {error}", row.key);

        let secret = dir.path().join("secret");
        std::fs::write(&secret, row.value).expect("secret file");
        let reference = format!("{{ file = \"{}\" }}", secret.display());
        load(&write_row(dir.path(), &row, &reference))
            .unwrap_or_else(|e| panic!("{} from a file: {e}", row.key));
    }
}

#[test]
fn a_removed_env_name_key_names_its_replacement() {
    for (removed, block, replacement) in [
        (
            "read_token_env = \"RUSTCDC_ADMIN_READ_TOKEN\"",
            "[admin]",
            "admin.read_token = { env = \"VAR\" } or { file = \"path\" }",
        ),
        (
            "audit_ip_salt_env = \"SALT\"",
            "[admin]",
            "admin.audit_ip_salt = { env = \"VAR\" }",
        ),
        (
            "password_env = \"REGISTRY_PASSWORD\"",
            "",
            "sink.codec.registry.password = { env = \"VAR\" }",
        ),
        (
            "username_env = \"REGISTRY_USER\"",
            "",
            "sink.codec.registry.username = \"name\", the user name itself",
        ),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let rest = if block.is_empty() {
            registry_sink(&format!("{removed}\n"))
        } else {
            format!("{HTTP_SINK}\n{block}\n{removed}\n")
        };
        let error = load(&fixture(dir.path(), PASSWORD, &rest))
            .expect_err(removed)
            .to_string();
        assert!(error.contains("was removed"), "{removed}: {error}");
        assert!(error.contains(replacement), "{removed}: {error}");
    }
}

#[test]
fn an_empty_admin_token_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let secret = dir.path().join("empty");
    std::fs::write(&secret, "  \n").expect("file");
    let error = load(&fixture(
        dir.path(),
        PASSWORD,
        &format!(
            "{HTTP_SINK}\n[admin]\nread_token = {{ file = \"{}\" }}\n",
            secret.display()
        ),
    ))
    .expect_err("an empty token")
    .to_string();
    assert!(error.contains("admin.read_token"), "{error}");
}

fn admin_value_error(key: &str, value: &str) -> String {
    let dir = tempfile::tempdir().expect("tempdir");
    let secret = dir.path().join("value");
    std::fs::write(&secret, value).expect("file");
    load(&fixture(
        dir.path(),
        PASSWORD,
        &format!(
            "{HTTP_SINK}\n[admin]\n{key} = {{ file = \"{}\" }}\n",
            secret.display()
        ),
    ))
    .expect_err(key)
    .to_string()
}

/// The error states the expected shape, never the value's: its length or prefix is part
/// of the key.
#[test]
fn an_undecodable_audit_signing_key_fails_the_load() {
    for value in [
        "not-hex-at-all",
        &AUDIT_KEY[..63],
        &format!("{AUDIT_KEY}00"),
    ] {
        let error = admin_value_error("audit_signing_key", value);
        assert!(
            error.contains("admin.audit_signing_key must be 64 hex characters"),
            "{error}"
        );
        assert!(!error.contains(value), "{error}");
        assert!(!error.contains(&value.len().to_string()), "{error}");
    }
}

#[test]
fn an_audit_salt_that_is_not_16_bytes_fails_the_load() {
    for value in [&AUDIT_SALT[..30], &format!("{AUDIT_SALT}00"), "zz"] {
        let error = admin_value_error("audit_ip_salt", value);
        assert!(
            error.contains("admin.audit_ip_salt must be 32 hex characters"),
            "{error}"
        );
    }
}

#[test]
fn a_state_url_without_a_password_may_be_literal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = "postgres://state@db.internal:5432/state";
    let refused = "postgres://state:pw@db.internal:5432/state";
    let backend = |url: &str| format!("{HTTP_SINK}\n[state.backend.postgresql]\nurl = \"{url}\"\n");
    let accepted = load(&fixture(dir.path(), PASSWORD, &backend(url)));
    let rejected = load(&fixture(dir.path(), PASSWORD, &backend(refused)));
    match (accepted, rejected) {
        (Ok(_), Err(error)) => {
            assert!(error.to_string().contains("is a secret"), "{error}");
            assert!(!error.to_string().contains("pw@"), "{error}");
        }
        (accepted, rejected) => panic!(
            "a password-free URL loads and one with a password does not: {:?} / {:?}",
            accepted.err().map(|e| e.to_string()),
            rejected.ok().map(|_| "loaded")
        ),
    }
}

/// A table whose keys the operator chooses may have one named `env` or `file`.
#[test]
fn a_free_form_table_with_one_env_or_file_key_is_not_a_reference() {
    let dir = tempfile::tempdir().expect("tempdir");
    for key in ["env", "file"] {
        let path = fixture(
            dir.path(),
            PASSWORD,
            &format!(
                "{HTTP_SINK}\n[sink.headers]\n{key} = \"prod\"\n\n\
                 [lineage]\njob = \"orders\"\ntags = {{ {key} = \"prod\" }}\n\n\
                 [[pipeline.transforms]]\nname = \"tag\"\n\
                 [[pipeline.transforms.actions]]\ntype = \"field_mapping\"\nset = {{ {key} = \"prod\" }}\n"
            ),
        );
        let config = load(&path).unwrap_or_else(|e| panic!("{key}: {e}"));
        assert_eq!(config.lineage.expect("lineage").tags[key], "prod");
    }
    // The values of such a table are still references.
    let path = fixture(
        dir.path(),
        PASSWORD,
        &format!("{HTTP_SINK}\n[sink.headers]\nX-Key = {{ env = \"CDC_LOADER_TEST_BEARER\" }}\n"),
    );
    let json = serde_json::to_value(load(&path).expect("loads")).expect("json");
    assert_eq!(json["sink"]["headers"]["X-Key"], "bearer-from-env");
}

/// A secret of the wrong type is named, never quoted.
#[test]
fn a_secret_that_is_not_a_string_is_refused_without_its_value() {
    let dir = tempfile::tempdir().expect("tempdir");
    for (value, leaked) in [("48151623", "48151623"), ("[\"hunter2\"]", "hunter2")] {
        let path = fixture(dir.path(), value, HTTP_SINK);
        let error = load(&path).expect_err("not a reference").to_string();
        assert!(error.contains("password is a secret"), "{error}");
        assert!(!error.contains(leaked), "{error}");
    }
}
