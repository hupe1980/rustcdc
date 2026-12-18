use std::process::Command;

#[test]
fn config_schema_is_offline_and_both_starters_validate() {
    let dir = tempfile::tempdir().unwrap();
    let command = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rustcdc"));
        cmd.current_dir(dir.path());
        cmd
    };
    let output = command()
        .args(["config-schema", "-c", "absent.toml"])
        .env("RUSTCDC_ADMIN__READ_TOKEN", "secret-sentinel")
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(output.stderr.is_empty());
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    assert_eq!(
        output.stdout.as_slice(),
        include_bytes!("../schema/config.json").as_slice()
    );
    let schema: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!schema.to_string().contains("secret-sentinel"));
    fn check_document(value: &serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                assert!(!map.contains_key("default"));
                assert!(
                    !map.contains_key("allOf"),
                    "Taplo 0.10 can overflow its stack during completion"
                );
                if let Some(reference) = map.get("$ref") {
                    assert!(reference.as_str().unwrap().starts_with("#/definitions/"));
                }
                map.values().for_each(check_document);
            }
            serde_json::Value::Array(items) => items.iter().for_each(check_document),
            _ => {}
        }
    }
    check_document(&schema);
    let validator = jsonschema::validator_for(&schema).unwrap();
    for profile in ["dev", "prod"] {
        let path = format!("{profile}.toml");
        let init = command()
            .args([
                "init",
                "--profile",
                profile,
                "--state-dir",
                "state",
                "--output",
                &path,
            ])
            .output()
            .unwrap();
        assert!(init.status.success(), "{init:?}");
        let text = std::fs::read_to_string(dir.path().join(path)).unwrap();
        let first = text.lines().next().unwrap();
        assert_eq!(
            first,
            format!(
                "#:schema https://raw.githubusercontent.com/hupe1980/rustcdc/v{}/crates/rustcdc-server/schema/config.json",
                env!("CARGO_PKG_VERSION")
            )
        );
        let config: serde_json::Value = toml::from_str(&text).unwrap();
        if let Err(err) = validator.validate(&config) {
            panic!("{profile} {} {err}", err.instance_path());
        }
    }
}

fn editor() -> jsonschema::Validator {
    let schema = serde_json::from_str(include_str!("../schema/config.json")).unwrap();
    jsonschema::validator_for(&schema).unwrap()
}

#[test]
fn editor_rejects_mistakes_at_the_correct_layer() {
    use serde_json::json;
    let validator = editor();
    let mut config = json!({
        "api_version":"v1",
        "source":{"postgres":{"host":"localhost","user":"cdc","password":{"file":"pg.password"},
            "database":"cdc","replication_slot_name":"slot","publication_name":"publication"}},
        "sink":{"type":"fan_out","sinks":[{"type":"stdout"},{"type":"fan_out","sinks":[{"type":"stdout"}]}]},
        "sinks":[{"name":"audit","type":"kafka","brokers":"localhost:9092","topic":"audit"}],
        "admin":{"read_token":{"env":"READ_TOKEN"}},
        "state":{"offset":{"dir":"state"},"schema_history":{"dir":"history"}}
    });
    assert!(validator.is_valid(&config));
    for (pointer, key, value) in [
        ("", "typo", json!(true)),
        ("", "api_version", json!("v9")),
        ("", "delivery_contract", json!("exactly_once")),
        ("/source", "kind", json!("postgres")),
        ("/source", "kind", json!("mysql")),
        ("/source", "table_include_list", json!(["public.orders"])),
        ("/source/postgres", "table_include_lst", json!([])),
        ("/source/postgres", "password", json!("literal")),
        (
            "/source/postgres",
            "password",
            json!({"env":"X","file":"x"}),
        ),
        ("/admin", "read_token", json!("literal")),
        ("/admin", "write_token_env", json!("X")),
        ("/sink/sinks/1/sinks/0", "type", json!("absent")),
        ("/sinks/0", "typo", json!("ignored")),
        ("/state", "dir", json!("ambiguous")),
    ] {
        let mut bad = config.clone();
        bad.pointer_mut(pointer).unwrap()[key] = value;
        assert!(!validator.is_valid(&bad), "accepted {pointer}/{key}");
    }
    config["source"]["type"] = json!("postgres");
    assert!(!validator.is_valid(&config));
    config["source"] = config["source"]["postgres"].take();
    config["source"]["type"] = json!("postgres");
    assert!(validator.is_valid(&config));
}

#[test]
fn published_configurations_match_the_schema() {
    use std::path::Path;
    fn check(path: &Path, validator: &jsonschema::Validator) -> usize {
        if path.is_dir() {
            return path
                .read_dir()
                .unwrap()
                .map(|file| check(&file.unwrap().path(), validator))
                .sum();
        }
        let text = match path.extension().and_then(|e| e.to_str()) {
            Some("toml" | "md") => std::fs::read_to_string(path).unwrap(),
            _ => return 0,
        };
        let mut examples = Vec::new();
        if path.extension().unwrap() == "toml" {
            examples.push(text);
        } else {
            for block in text.split("```toml").skip(1) {
                let body = block.split("```").next().unwrap();
                // Section snippets are common. A full config still counts if one
                // required section disappears or api_version is misspelled.
                if !body.contains("# ...")
                    && ((body.contains("api_version")
                        && (body.contains("[source") || body.contains("[sink")))
                        || (body.contains("[source")
                            && body.contains("[sink")
                            && body.contains("[state")))
                {
                    examples.push(body.to_owned());
                }
            }
            for block in text.split("  config.toml: |\n").skip(1) {
                examples.push(
                    block
                        .lines()
                        .take_while(|line| line.is_empty() || line.starts_with("    "))
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
            }
        }
        for body in &examples {
            let value: serde_json::Value =
                toml::from_str(body).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            if let Err(error) = validator.validate(&value) {
                panic!("{} at {}: {error}", path.display(), error.instance_path());
            }
        }
        examples.len()
    }
    let schema = editor();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    assert!(check(&repo.join("demo"), &schema) > 0);
    assert!(check(&repo.join("site/content"), &schema) > 0);
    check(&repo.join("docker"), &schema);
    check(&repo.join("README.md"), &schema);
    assert!(check(&repo.join("crates/rustcdc-server/README.md"), &schema) > 0);
    assert!(check(&repo.join("site/content/docs/operations.md"), &schema) > 0);
}

#[test]
fn offline_init_preserves_values_and_existing_files() {
    let dir = tempfile::tempdir().unwrap();
    let schema = dir.path().join("nested/rustcdc.schema.json");
    let starter = dir.path().join("nested/cdc.toml");
    let state = r#"local "state"\data"#;
    let init = || {
        Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .current_dir(dir.path())
            .args([
                "init",
                "--offline",
                "--force",
                "--profile",
                "prod",
                "--output",
                "nested/cdc.toml",
                "--state-dir",
                state,
            ])
            .output()
            .unwrap()
    };
    let result = init();
    assert!(result.status.success(), "{result:?}");
    let text = std::fs::read_to_string(&starter).unwrap();
    assert_eq!(text.lines().next(), Some("#:schema ./rustcdc.schema.json"));
    let value: serde_json::Value = toml::from_str(&text).unwrap();
    assert_eq!(value["state"]["dir"], state);
    assert_eq!(
        value["admin"]["notification_log_file"],
        format!("{state}/admin-notifications.jsonl")
    );
    assert!(editor().is_valid(&value));
    assert_eq!(
        std::fs::read(&schema).unwrap(),
        include_bytes!("../schema/config.json").as_slice()
    );
    std::fs::write(&schema, "keep schema").unwrap();
    std::fs::write(&starter, "keep config").unwrap();
    let conflict = init();
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("rustcdc.schema.json"));
    assert_eq!(std::fs::read_to_string(schema).unwrap(), "keep schema");
    assert_eq!(std::fs::read_to_string(starter).unwrap(), "keep config");
}

#[test]
fn offline_output_cannot_alias_the_schema() {
    let dir = tempfile::tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .current_dir(dir.path())
        .args([
            "init",
            "--offline",
            "--force",
            "--output",
            "RUSTCDC.SCHEMA.JSON",
            "--state-dir",
            "state",
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("rustcdc.schema.json"));
    assert!(!dir.path().join("rustcdc.schema.json").exists());
}
