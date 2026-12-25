//! The `RUSTCDC_*` overlay, through the binary, so no variable reaches another test's `load()`.

use std::process::Command;

fn validate(dir: &std::path::Path, overlay: &[(&str, &str)]) -> std::process::Output {
    let path = dir.join("cdc.toml");
    std::fs::write(
        &path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
user = "cdc_user"
password = {{ env = "OVERLAY_TEST_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc"

[state]
dir = "{}"
"#,
            dir.join("state").display()
        ),
    )
    .expect("write config");
    Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .args(["validate-config", "--print-json", "--config-file"])
        .arg(&path)
        .env("OVERLAY_TEST_PASSWORD", "secret")
        .envs(overlay.iter().copied())
        .output()
        .expect("run rustcdc")
}

/// A value is read as the type its setting has: text stays exactly the text exported.
#[test]
fn an_overlay_value_takes_the_type_of_its_setting() {
    let dir = tempfile::tempdir().expect("tempdir");
    for text in ["4815162342", "true", "1.5", "[a]", "\"quoted\"", " padded "] {
        let out = validate(
            dir.path(),
            &[
                ("RUSTCDC_SOURCE__POSTGRES__PASSWORD", text),
                ("RUSTCDC_SOURCE__POSTGRES__DATABASE", text),
                ("RUSTCDC_SOURCE__POSTGRES__PORT", "6543"),
                (
                    "RUSTCDC_SOURCE__POSTGRES__TABLE_INCLUDE_LIST",
                    "[public.orders]",
                ),
            ],
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{text}: {stderr}");
        // Standard output is the JSON document and nothing else.
        let json: serde_json::Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&out.stdout)));
        let source = &json["source"];
        assert_eq!(source["database"], text);
        assert_eq!(source["port"], 6543);
        assert_eq!(source["table_include_list"][0], "public.orders");
        assert_eq!(source["password"], "[REDACTED]");
    }
}

/// A value of the wrong type names its setting.
#[test]
fn an_overlay_value_of_the_wrong_type_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = validate(dir.path(), &[("RUSTCDC_SOURCE__POSTGRES__PORT", "high")]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("port"));
}
