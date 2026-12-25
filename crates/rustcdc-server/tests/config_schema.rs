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

/// The schema for part of a configuration: the same keys and values, nothing required.
fn fragment_editor() -> jsonschema::Validator {
    fn relax(node: &mut serde_json::Value) {
        match node {
            serde_json::Value::Object(map) => {
                if map.get("required").is_some_and(serde_json::Value::is_array) {
                    map.remove("required");
                }
                map.remove("not"); // Only rules out key combinations.
                // Without a required discriminator several variants can match.
                if let Some(variants) = map.remove("oneOf") {
                    map.insert("anyOf".into(), variants);
                }
                map.values_mut().for_each(relax);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(relax),
            _ => {}
        }
    }
    let mut schema = serde_json::from_str(include_str!("../schema/config.json")).unwrap();
    relax(&mut schema);
    jsonschema::validator_for(&schema).unwrap()
}

/// The TOML examples of a document, with the line each starts on.
fn toml_examples(markdown: &str) -> Vec<(usize, String)> {
    let mut examples = Vec::new();
    let mut open: Option<(&str, usize, String)> = None;
    for (index, line) in markdown.lines().enumerate() {
        let text = line.trim_start();
        match &mut open {
            Some((close, start, body)) => {
                if text.starts_with(*close) {
                    examples.push((*start, std::mem::take(body)));
                    open = None;
                } else {
                    body.push_str(line);
                    body.push('\n');
                }
            }
            None if text.starts_with("```toml") => {
                open = Some(("```", index + 1, String::new()));
            }
            None if text == "config.toml: |" => {
                let body: Vec<_> = markdown
                    .lines()
                    .skip(index + 1)
                    .take_while(|line| line.is_empty() || line.starts_with("    "))
                    .collect();
                examples.push((index + 1, body.join("\n")));
            }
            None => {}
        }
    }
    examples
}

/// What is wrong with an example, if anything. Every example is checked, a fragment against
/// the schema without its required keys: a key under the wrong table is a mistake a reader
/// copies, whatever the example leaves out.
fn example_error(body: &str) -> Option<String> {
    use std::sync::LazyLock;
    static WHOLE: LazyLock<jsonschema::Validator> = LazyLock::new(editor);
    static FRAGMENT: LazyLock<jsonschema::Validator> = LazyLock::new(fragment_editor);

    let value: serde_json::Value = match toml::from_str(body) {
        Ok(value) => value,
        Err(error) => return Some(error.to_string()),
    };
    let has = |key: &str| value.get(key).is_some();
    if [
        "package",
        "dependencies",
        "dev-dependencies",
        "features",
        "profile",
    ]
    .into_iter()
    .any(has)
    {
        return None; // A Cargo manifest.
    }
    if has("tests") {
        return None; // A test file; `the_published_examples_pass` runs those.
    }
    let whole = (has("api_version") && (has("source") || has("sink")))
        || (has("source") && has("sink") && has("state"));
    let validator = if whole && !body.contains("# ...") {
        &WHOLE
    } else {
        &FRAGMENT
    };
    validator
        .validate(&value)
        .err()
        .map(|error| format!("{}: {error}", error.instance_path()))
}

#[test]
fn published_configurations_match_the_schema() {
    use std::path::Path;
    fn check(path: &Path, errors: &mut Vec<String>) -> usize {
        if path.is_dir() {
            return path
                .read_dir()
                .unwrap()
                .map(|file| check(&file.unwrap().path(), errors))
                .sum();
        }
        let examples = match path.extension().and_then(|e| e.to_str()) {
            Some("toml") => vec![(1, std::fs::read_to_string(path).unwrap())],
            Some("md") => toml_examples(&std::fs::read_to_string(path).unwrap()),
            _ => return 0,
        };
        for (line, body) in &examples {
            if let Some(error) = example_error(body) {
                let error: String = error.chars().take(300).collect();
                errors.push(format!("{}:{line}: {error}", path.display()));
            }
        }
        examples.len()
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut errors = Vec::new();
    check(&repo.join("docker"), &mut errors);
    check(&repo.join("README.md"), &mut errors);
    // The floors catch an extractor that stopped finding examples, not a shorter guide.
    for (path, at_least) in [
        ("demo", 1),
        ("site/content", 75),
        ("crates/rustcdc-server/README.md", 1),
    ] {
        assert!(check(&repo.join(path), &mut errors) >= at_least, "{path}");
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn a_misplaced_or_misspelt_key_in_a_fragment_is_an_error() {
    for (body, ok) in [
        (
            "[sink]\ntype = \"http\"\nurl = \"https://x\"\nmax_retries = 5",
            true,
        ),
        ("[sink]\nrecord_headers = \"none\"", true),
        // A key after a sub-table header belongs to that table.
        (
            "[sink]\ntype = \"http\"\n[sink.signing]\nscheme = \"ed25519\"\nmax_retries = 5",
            false,
        ),
        ("record_headers = \"none\"", false),
        ("[sink.security.sasl]\nmechanism = \"scram_sha512\"", false),
        ("[sink]\ntype = \"stdout\"\nurl = \"https://x\"", false),
        ("[admin]\nread_token = \"literal\"", false),
        ("[sink]\n[sink]", false),
    ] {
        assert_eq!(example_error(body).is_none(), ok, "{body}");
    }
    let markdown = "text\n```toml\n[sink]\n```\n  ```toml\n  a = 1\n  ```\n";
    let lines: Vec<_> = toml_examples(markdown).into_iter().map(|e| e.0).collect();
    assert_eq!(lines, [2, 5]);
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
