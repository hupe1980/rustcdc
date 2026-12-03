//! Loader tests for `[lineage]`, through the real `load()`.

use std::path::{Path, PathBuf};

use super::load;

pub(crate) fn lineage_fixture(dir: &Path, lineage: &str) -> PathBuf {
    let config_path = dir.join("cdc.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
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

{lineage}
"#,
            dir.join("state").display()
        ),
    )
    .expect("write config");
    config_path
}

fn error_for(lineage: &str) -> String {
    let dir = tempfile::tempdir().expect("tempdir");
    load(&lineage_fixture(dir.path(), lineage))
        .expect_err("the lineage section is refused")
        .to_string()
}

#[test]
fn two_lines_turn_lineage_on_with_its_defaults() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load(&lineage_fixture(
        dir.path(),
        "[lineage]\njob = \"orders-cdc\"\nurl = \"https://lineage.example.com\"\n",
    ))
    .expect("loads");
    let lineage = config.lineage.expect("declared, so on");
    assert_eq!(lineage.job, "orders-cdc");
    assert_eq!(lineage.namespace, "rustcdc");
    assert_eq!(lineage.interval_secs, 10);
    assert!(!lineage.allow_insecure);
}

#[test]
fn no_section_means_off() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load(&lineage_fixture(dir.path(), "")).expect("loads");
    assert!(config.lineage.is_none());
}

#[test]
fn plaintext_to_a_remote_backend_is_refused_unless_allowed() {
    let error = error_for("[lineage]\njob = \"j\"\nurl = \"http://marquez.internal:5000\"\n");
    assert!(error.contains("lineage.url"), "{error}");
    assert!(error.contains("lineage.allow_insecure"), "{error}");

    let dir = tempfile::tempdir().expect("tempdir");
    for lineage in [
        "[lineage]\njob = \"j\"\nurl = \"http://127.0.0.1:5000\"\n",
        "[lineage]\njob = \"j\"\nurl = \"http://[::1]:5000\"\n",
        "[lineage]\njob = \"j\"\nurl = \"http://marquez.internal:5000\"\nallow_insecure = true\n",
    ] {
        load(&lineage_fixture(dir.path(), lineage)).unwrap_or_else(|e| panic!("{lineage}: {e}"));
    }
}

#[test]
fn credentials_in_the_url_are_refused_without_echoing_them() {
    let error =
        error_for("[lineage]\njob = \"j\"\nurl = \"https://user:hunter2@lineage.example.com\"\n");
    assert!(error.contains("must not carry credentials"), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
}

#[test]
fn a_literal_api_key_is_refused() {
    let error = error_for(
        "[lineage]\njob = \"j\"\nurl = \"https://lineage.example.com\"\napi_key = \"s3cret\"\n",
    );
    assert!(error.contains("lineage.api_key"), "{error}");
    assert!(!error.contains("s3cret"), "{error}");
}

#[test]
fn settings_that_would_do_nothing_are_refused() {
    let error =
        error_for("[lineage]\njob = \"j\"\napi_key = { env = \"CDC_TEST_SOURCE_PASSWORD\" }\n");
    assert!(error.contains("without lineage.url"), "{error}");
}

#[test]
fn the_remaining_rules_name_their_key() {
    for (lineage, key) in [
        ("[lineage]\njob = \" \"\n", "lineage.job"),
        (
            "[lineage]\njob = \"j\"\nnamespace = \"\"\n",
            "lineage.namespace",
        ),
        (
            "[lineage]\njob = \"j\"\ninterval_secs = 0\n",
            "lineage.interval_secs",
        ),
        (
            "[lineage]\njob = \"j\"\ninterval_secs = 3601\n",
            "lineage.interval_secs",
        ),
        (
            "[lineage]\njob = \"j\"\nsource_namespace = \"db:5432\"\n",
            "lineage.source_namespace",
        ),
        ("[lineage]\njob = \"j\"\nurl = \"ftp://x\"\n", "lineage.url"),
        (
            "[lineage]\njob = \"j\"\nurl = \"lineage.example.com\"\n",
            "lineage.url",
        ),
    ] {
        let error = error_for(lineage);
        assert!(error.contains(key), "{lineage}: {error}");
    }
}

#[test]
fn a_mistyped_key_is_refused() {
    let error = error_for("[lineage]\njob = \"j\"\nurll = \"https://x\"\n");
    assert!(error.contains("lineage.urll"), "{error}");
}
