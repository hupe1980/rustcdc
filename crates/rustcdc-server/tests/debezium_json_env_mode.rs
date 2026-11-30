//! A `debezium_json` mode set through the `RUSTCDC_*` environment overlay is rejected.
//!
//! The loader's typo check reads only the file, so the codec's own table has to refuse an
//! unknown key that arrives through the environment. It runs the binary, so the variable
//! reaches no other test's `load()`.

#[test]
fn debezium_json_rejects_a_mode_set_through_the_environment() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("cdc.toml");
    std::fs::write(
        &path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
user = "cdc_user"
password = {{ env = "DEBEZIUM_ENV_TEST_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "dbz.${{schema}}.${{table}}"

[sink.codec]
type = "debezium_json"

[state]
dir = "{}"
"#,
            dir.path().join("state").display()
        ),
    )
    .expect("write config");

    let validate = |mode: Option<&str>| {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_rustcdc"));
        command
            .args(["validate-config", "--config-file"])
            .arg(&path)
            .env("DEBEZIUM_ENV_TEST_PASSWORD", "secret");
        if let Some(mode) = mode {
            command.env("RUSTCDC_SINK__CODEC__TIME_PRECISION_MODE", mode);
        }
        command.output().expect("run rustcdc")
    };

    let control = validate(None);
    assert!(
        control.status.success(),
        "without the variable the configuration is valid: {}",
        String::from_utf8_lossy(&control.stderr)
    );
    let rejected = validate(Some("connect"));
    let stderr = String::from_utf8_lossy(&rejected.stderr);
    assert!(!rejected.status.success(), "the mode must be rejected");
    assert!(stderr.contains("time_precision_mode"), "{stderr}");
}
