use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use std::path::Path;

use super::schema::{
    AdminProbeAuthMode, AppConfig, DeliveryContract, KNOWN_SOURCE_DRIVERS, SinkConfig, StateBackend,
};
use super::shape::Shape;
use super::source_profile::validate_source_config;
use crate::error::ConfigError;
use crate::token_manifest_policy;

/// Load the configuration from (in ascending priority):
///
/// 1. The TOML file at `config_path`
/// 2. Environment variables prefixed with `RUSTCDC_`, using `__` as the nested-key separator (e.g.
///    `RUSTCDC_SOURCE__POSTGRES__HOST` → `source.postgres.host`). A setting that takes text gets
///    the variable's text as it is; any other is parsed as a TOML value.
///
/// The caller applies any CLI overrides on top of the returned `AppConfig`.
pub fn load(config_path: &Path) -> Result<AppConfig, ConfigError> {
    load_and_migrate(config_path)
}

pub fn load_and_migrate(config_path: &Path) -> Result<AppConfig, ConfigError> {
    let file_only: serde_json::Value = Figment::new()
        .merge(Toml::file(config_path))
        .extract()
        .map_err(|e| ConfigError::Load(Box::new(e)))?;

    let raw: serde_json::Value = overlay_environment(Figment::new().merge(Toml::file(config_path)))
        .extract()
        .map_err(|e| ConfigError::Load(Box::new(e)))?;

    let mut migrated_raw =
        super::migrations::load_and_migrate_value(raw, AppConfig::SUPPORTED_API_VERSION)?;

    // Resolve `{ env = "VAR" }` and `{ file = "path" }` references so every
    // secret-bearing field can be populated without embedding plaintext credentials in
    // the file.
    let base_dir = config_path.parent().unwrap_or_else(|| Path::new("."));
    resolve_secret_references(&mut migrated_raw, &Shape::root(), "", base_dir)?;

    reject_uncompiled_source_driver(&migrated_raw)?;
    reject_removed_delivery_contracts(&migrated_raw)?;
    reject_relocated_http_dlq(&migrated_raw)?;

    // The path names the key; serde's own message names only the value it disliked.
    let source_path = source_key_path(&migrated_raw);
    let mut config: AppConfig = serde_path_to_error::deserialize(migrated_raw).map_err(|e| {
        let path = match e.path().to_string() {
            path if path == "source" => source_path.unwrap_or(path),
            path => path,
        };
        let inner = e.into_inner();
        if path == "." {
            ConfigError::Invalid(inner.to_string())
        } else {
            ConfigError::Invalid(format!("{path}: {inner}"))
        }
    })?;

    let state_shorthand = file_only.pointer("/state/backend").is_some();
    let file_migrated =
        super::migrations::load_and_migrate_value(file_only, AppConfig::SUPPORTED_API_VERSION).ok();
    let round_tripped = serde_json::to_value(&config)
        .map_err(|e| ConfigError::Invalid(format!("failed to re-serialise configuration: {e}")))?;

    // Checked on the *file* before its references resolve: afterwards a value from `{ env }`
    // and one pasted into the file look the same. A `RUSTCDC_` overlay value comes from the
    // environment, which is where a secret belongs, so it is not a literal.
    if let Some(file_migrated) = &file_migrated {
        reject_literal_secrets(file_migrated, &round_tripped, state_shorthand)?;
    }

    // Typo detection runs against the *file*, never the env-merged document. The
    // `RUSTCDC_` prefix is a shared namespace: `RUSTCDC_ADMIN_READ_TOKEN` and
    // `RUSTCDC_LOG_LEVEL` are read by name elsewhere and are not config keys at all,
    // so diffing the merged document would reject the project's own documented
    // environment variables. A key an operator exports deliberately is also a much
    // weaker typo signal than one they wrote into a config file.
    if let Some(mut file_raw) = file_migrated {
        // Errors here were already reported by the merged pass above; a file that only
        // parses with the env overlay applied simply skips the check.
        if resolve_secret_references(&mut file_raw, &Shape::root(), "", base_dir).is_ok() {
            reject_unknown_config_keys(&file_raw, &round_tripped)?;
        }
    }

    resolve_registry_refs(&mut config)?;
    resolve_debezium_json_database(&mut config);
    validate(&config)?;
    Ok(config)
}

fn overlay_environment(file: Figment) -> Figment {
    Env::prefixed("RUSTCDC_")
        .iter()
        .fold(file, |figment, (key, text)| {
            // RUSTCDC_SOURCE__POSTGRES__HOST  →  source.postgres.host
            let path = key.as_str().to_lowercase().replace("__", ".");
            // Parsed, an all-digit password is a number and `[a]` a list.
            let value = if Shape::at(&path).takes_text() {
                figment::value::Value::from(text)
            } else {
                match text.parse() {
                    Ok(value) => value,
                    Err(infallible) => match infallible {},
                }
            };
            figment.merge(Serialized::default(&path, value))
        })
}

/// Reject configuration keys the schema does not recognise.
///
/// `#[serde(deny_unknown_fields)]` cannot be combined with the `#[serde(flatten)]` that
/// `SourceConfig`, `NamedSinkConfig` and `RegistryBinding` use. So the check runs after parsing:
/// re-serialise the parsed `AppConfig` and diff its key paths against the raw document. Anything
/// absent from the round trip was dropped.
///
/// A misspelled `table_include_list` would otherwise capture **every table in the database**.
pub(super) fn reject_unknown_config_keys(
    raw: &serde_json::Value,
    round_tripped: &serde_json::Value,
) -> Result<(), ConfigError> {
    let mut unknown = Vec::new();
    collect_unknown_keys(raw, round_tripped, String::new(), &mut unknown);

    if unknown.is_empty() {
        return Ok(());
    }
    unknown.sort();
    let removed: Vec<String> = unknown
        .iter()
        .filter_map(|path| removed_key(path))
        .collect();
    if !removed.is_empty() {
        return Err(ConfigError::Invalid(removed.join("; ")));
    }
    Err(ConfigError::Invalid(format!(
        "unrecognised configuration key(s): {}. A key the schema does not know is \
         silently ignored, so a typo does not disable a setting — it leaves the default \
         in place. Check the spelling and the table it sits under against \
         https://hupe1980.github.io/rustcdc/docs/configuration/.",
        unknown.join(", ")
    )))
}

/// Keys that named an environment variable, and what replaced them.
const REMOVED_ENV_NAME_KEYS: [(&str, &str); 7] = [
    ("username_env", "username"),
    ("password_env", "password"),
    ("token_env", "token"),
    ("read_token_env", "read_token"),
    ("write_token_env", "write_token"),
    ("audit_signing_key_env", "audit_signing_key"),
    ("audit_ip_salt_env", "audit_ip_salt"),
];

/// What to write instead of a removed key, if `path` ends in one.
fn removed_key(path: &str) -> Option<String> {
    let (parent, key) = path.rsplit_once('.').unwrap_or(("", path));
    let (_, replacement) = REMOVED_ENV_NAME_KEYS.iter().find(|(old, _)| *old == key)?;
    let new_path = if parent.is_empty() {
        (*replacement).to_string()
    } else {
        format!("{parent}.{replacement}")
    };
    Some(if *replacement == "username" {
        format!("{path} was removed: write {new_path} = \"name\", the user name itself")
    } else {
        format!(
            "{path} was removed: write {new_path} = {{ env = \"VAR\" }} or {{ file = \"path\" }}, \
             naming the variable or file the value is in"
        )
    })
}

/// Walk `raw` against the round-tripped document, recording paths that only exist in
/// `raw`.
///
/// Arrays are compared element-wise by index; a length difference is not itself an
/// error, because `skip_serializing_if` can legitimately shorten the output.
fn collect_unknown_keys(
    raw: &serde_json::Value,
    known: &serde_json::Value,
    path: String,
    unknown: &mut Vec<String>,
) {
    match (raw, known) {
        (serde_json::Value::Object(raw_map), serde_json::Value::Object(known_map)) => {
            for (key, raw_child) in raw_map {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match known_map.get(key) {
                    Some(known_child) => {
                        collect_unknown_keys(raw_child, known_child, child_path, unknown)
                    }
                    // A secret that resolved to a plain string, or a field the parsed
                    // form represents differently, still round-trips under its own key —
                    // so a genuinely missing key is a key the schema never had.
                    None => unknown.push(child_path),
                }
            }
        }
        (serde_json::Value::Array(raw_items), serde_json::Value::Array(known_items)) => {
            for (index, raw_item) in raw_items.iter().enumerate() {
                if let Some(known_item) = known_items.get(index) {
                    collect_unknown_keys(raw_item, known_item, format!("{path}[{index}]"), unknown);
                }
            }
        }
        _ => {}
    }
}

/// The HTTP sink's private dead-letter queue moved to the top-level `[dlq]` section.
///
/// Quarantining is a pipeline concern: every sink needs it, and whether an event is
/// permanently undeliverable is decided by the error classification rather than by the
/// transport. Ignoring the old key silently would leave an operator who configured a DLQ
/// with none, and they would not find out until the first poison event took the pipeline
/// down.
fn reject_relocated_http_dlq(raw: &serde_json::Value) -> Result<(), ConfigError> {
    let uses_old_key = |sink: &serde_json::Value| -> bool {
        sink.get("dlq_path").is_some() || sink.get("dlq_max_bytes").is_some()
    };

    let mut offenders = Vec::new();
    if raw.get("sink").is_some_and(uses_old_key) {
        offenders.push("sink".to_string());
    }
    if let Some(sinks) = raw.get("sinks").and_then(serde_json::Value::as_array) {
        for (index, named) in sinks.iter().enumerate() {
            if named.get("sink").is_some_and(uses_old_key) {
                offenders.push(format!("sinks[{index}].sink"));
            }
        }
    }

    if offenders.is_empty() {
        return Ok(());
    }

    Err(ConfigError::Invalid(format!(
        "`dlq_path` / `dlq_max_bytes` under {} were removed. The dead-letter queue is \
         now a top-level `[dlq]` section that applies to every sink and can target a \
         file or a Kafka topic:\n\n\
         \x20 [dlq]\n\
         \x20 enabled   = true\n\
         \x20 type      = \"file\"            # or \"kafka\"\n\
         \x20 path      = \"/var/lib/rustcdc/dlq.jsonl\"\n\
         \x20 max_bytes = 134217728\n\n\
         Note that it is now opt-in: quarantining advances the checkpoint past an event \
         that was never delivered, which is data loss — recorded rather than silent, but \
         loss. Without `[dlq]` the pipeline halts on a permanently undeliverable event.",
        offenders.join(", ")
    )))
}

/// The key under `[source]` that fails to deserialize, as `source.<key>`.
///
/// `[source]` is one flattened table tagged by `type`, so serde reports any error inside it
/// at `source`. Deserializing the fields again as the named driver's own configuration
/// finds the key. Only called on the failure path.
fn source_key_path(raw: &serde_json::Value) -> Option<String> {
    fn failing_key<T: serde::de::DeserializeOwned>(fields: serde_json::Value) -> Option<String> {
        serde_path_to_error::deserialize::<_, T>(fields)
            .err()
            .map(|error| error.path().to_string())
    }
    let source = raw.get("source")?.as_object()?;
    let mut fields = source.clone();
    fields.remove("type");
    fields.remove("require_primary");
    let fields = serde_json::Value::Object(fields);
    let key = match source.get("type")?.as_str()? {
        #[cfg(feature = "postgres")]
        "postgres" => failing_key::<rustcdc::PostgresSourceConfig>(fields),
        #[cfg(feature = "mysql")]
        "mysql" => failing_key::<rustcdc::MysqlSourceConfig>(fields),
        #[cfg(feature = "mysql")]
        "mariadb" => failing_key::<rustcdc::MariaDbSourceConfig>(fields),
        #[cfg(feature = "sqlserver")]
        "sqlserver" | "mssql" => failing_key::<super::source::SqlServerProfileConfig>(fields),
        _ => None,
    }?;
    Some(format!("source.{key}"))
}

/// Reject a `[source]` naming a connector this binary was not built with.
///
/// `SourceDriver`'s variants are `#[cfg]`-gated, so serde would answer `unknown variant
/// \`sqlserver\``, which reads as "there is no such connector" and does not name the feature to
/// rebuild with. Runs before deserialization for that reason. A name missing from
/// [`KNOWN_SOURCE_DRIVERS`] falls through to serde, so a typo still gets the list of what is
/// valid.
fn reject_uncompiled_source_driver(raw: &serde_json::Value) -> Result<(), ConfigError> {
    let Some(requested) = raw
        .get("source")
        .and_then(|source| source.get("type"))
        .and_then(serde_json::Value::as_str)
    else {
        return Ok(());
    };

    let Some(entry) = KNOWN_SOURCE_DRIVERS
        .iter()
        .find(|entry| entry.matches(requested))
    else {
        // Not a connector this project has ever had. Let serde report it against the
        // variants that *are* compiled in, which is the more useful list for a typo.
        return Ok(());
    };

    if entry.compiled {
        return Ok(());
    }

    let available: Vec<&str> = KNOWN_SOURCE_DRIVERS
        .iter()
        .filter(|entry| entry.compiled)
        .map(|entry| entry.name)
        .collect();
    let available = if available.is_empty() {
        "none — this binary was built with no source connectors at all".to_string()
    } else {
        available.join(", ")
    };

    Err(ConfigError::InvalidSource(format!(
        "source type \"{requested}\" is a connector this binary was not built with. \
         Connectors are opt-in cargo features so that a deployment does not link TLS \
         stacks and dependencies it never uses. Rebuild with `--features {feature}` \
         (or `--all-features`), or use the published container image, which carries \
         every connector. Compiled in this binary: {available}.",
        feature = entry.feature,
    )))
}

/// Reject `delivery_contract` values that were removed, naming the replacement.
///
/// Serde would otherwise report `unknown variant "at_most_once"` and list the valid
/// ones, which tells an operator *what* is wrong but not *why* it went away or what to
/// do — and a configuration naming `at_most_once` has been receiving at-least-once.
fn reject_removed_delivery_contracts(raw: &serde_json::Value) -> Result<(), ConfigError> {
    if raw
        .get("delivery_contract")
        .and_then(serde_json::Value::as_str)
        == Some("at_most_once")
    {
        return Err(ConfigError::Invalid(
            "delivery_contract = \"at_most_once\" was removed. It was accepted but never \
             implemented — the checkpoint still advanced after delivery, so deployments \
             that selected it silently received at_least_once. It is not being fixed \
             because delivery is batched: advancing the checkpoint before a batch skips \
             an arbitrary suffix of that batch on failure, not a single event, so the \
             loss boundary is unpredictable. Use delivery_contract = \"at_least_once\" \
             and deduplicate in the sink on a key you control."
                .to_string(),
        ));
    }
    Ok(())
}

/// Every `debezium_json` codec in the configuration, with the sink path an error names.
fn debezium_json_codecs(
    config: &mut AppConfig,
) -> Vec<(String, &mut super::codec::DebeziumJsonCodecConfig)> {
    fn collect<'a>(
        path: String,
        sink: &'a mut SinkConfig,
        out: &mut Vec<(String, &'a mut super::codec::DebeziumJsonCodecConfig)>,
    ) {
        let codec = match sink {
            SinkConfig::Fan(fan) => {
                for (i, child) in fan.sinks.iter_mut().enumerate() {
                    collect(format!("{path}.sinks[{i}]"), &mut child.sink, out);
                }
                return;
            }
            SinkConfig::Kafka(kafka) => kafka.codec.as_mut(),
            SinkConfig::Http(http) => http.codec.as_mut(),
            _ => None,
        };
        if let Some(super::codec::CodecConfig::DebeziumJson(codec)) = codec {
            out.push((path, codec));
        }
    }
    let mut out = Vec::new();
    collect("sink".to_string(), &mut config.sink, &mut out);
    for named in &mut config.sinks {
        collect(format!("sinks.{}", named.name), &mut named.sink, &mut out);
    }
    out
}

/// `source.db` defaults to the database the PostgreSQL source reads.
fn resolve_debezium_json_database(config: &mut AppConfig) {
    #[cfg(feature = "postgres")]
    let database = match &config.source.driver {
        super::source::SourceDriver::Postgres(postgres) => Some(postgres.database.clone()),
        #[allow(unreachable_patterns)]
        _ => None,
    };
    #[cfg(not(feature = "postgres"))]
    let database: Option<String> = None;
    for (_, codec) in debezium_json_codecs(config) {
        if codec.database.is_none() {
            codec.database.clone_from(&database);
        }
    }
}

/// A typed Iceberg table takes its columns from each row's shape, which `row_shape = "id"`
/// delivers without columns: every row would be dead-lettered. Refused here instead.
fn validate_iceberg_typed_tables(config: &AppConfig) -> Result<(), ConfigError> {
    if config.runtime.row_shape != super::schema::RowShapeDelivery::Id {
        return Ok(());
    }
    let typed = leaf_sinks(config).into_iter().find(|(_, sink)| {
        matches!(sink, SinkConfig::Iceberg(iceberg)
            if iceberg.layout == super::sink::IcebergLayout::TablePerSource)
    });
    match typed {
        None => Ok(()),
        Some((path, _)) => Err(ConfigError::Invalid(format!(
            "{path}: layout = \"table_per_source\" types each table from the row's shape, and \
             runtime.row_shape = \"id\" delivers shapes without their columns. Remove \
             runtime.row_shape, or set layout = \"event_log\""
        ))),
    }
}

/// The `debezium_json` codec types every value from the row's shape, and its type mappings
/// are PostgreSQL's. A configuration that removes the shape, or reads another database,
/// would fail every event at encode time; it fails here instead, naming the setting.
fn validate_debezium_json(config: &AppConfig) -> Result<(), ConfigError> {
    let mut probe = config.clone();
    let Some((path, _)) = debezium_json_codecs(&mut probe).into_iter().next() else {
        return Ok(());
    };
    #[cfg(feature = "postgres")]
    let postgres = matches!(
        config.source.driver,
        super::source::SourceDriver::Postgres(_)
    );
    #[cfg(not(feature = "postgres"))]
    let postgres = false;
    if !postgres {
        return Err(ConfigError::Invalid(format!(
            "{path}.codec.type = \"debezium_json\" requires a PostgreSQL source: its type \
             mappings are Debezium's PostgreSQL connector's"
        )));
    }
    if config.runtime.row_shape == super::schema::RowShapeDelivery::Id {
        return Err(ConfigError::Invalid(format!(
            "{path}.codec.type = \"debezium_json\" cannot be used with runtime.row_shape = \
             \"id\": the codec types each value from the row's full shape. Remove \
             runtime.row_shape, or choose another codec"
        )));
    }
    if config.pipeline.transform_runtime.mode == super::pipeline::TransformRuntimeMode::Wasm {
        return Err(ConfigError::Invalid(format!(
            "{path}.codec.type = \"debezium_json\" cannot be used with \
             pipeline.transform_runtime.mode = \"wasm\": a WASM module removes the row's \
             shape, which the codec types every value from"
        )));
    }
    for rule in &config.pipeline.transforms {
        for action in &rule.actions {
            use super::pipeline::TransformActionConfig as Action;
            // A filter drops whole events and a route renames the table; neither changes
            // a row, so both keep its shape. Every other action can.
            if matches!(action, Action::Filter { .. } | Action::Route { .. }) {
                continue;
            }
            return Err(ConfigError::Invalid(format!(
                "{path}.codec.type = \"debezium_json\" cannot be used with the transform \
                 \"{}\": it rewrites rows, which removes the shape the codec types every \
                 value from. Only `filter` and `route` actions keep it",
                rule.name
            )));
        }
    }
    Ok(())
}

/// Inline every `registry_ref = "<name>"` from the shared `[registries.<name>]` pool, so everything
/// downstream sees one shape.
fn resolve_registry_refs(config: &mut AppConfig) -> Result<(), ConfigError> {
    let pool = config.registries.clone();

    for (name, registry) in &pool {
        registry
            .validate()
            .map_err(|e| ConfigError::Invalid(format!("registries.{name}: {e}")))?;
    }

    let mut sinks: Vec<(String, &mut SinkConfig)> = vec![("sink".to_string(), &mut config.sink)];
    for named in &mut config.sinks {
        sinks.push((format!("sinks.{}", named.name), &mut named.sink));
    }

    for (path, sink) in sinks {
        resolve_sink_registry_refs(&path, sink, &pool)?;
    }
    Ok(())
}

fn resolve_sink_registry_refs(
    path: &str,
    sink: &mut SinkConfig,
    pool: &std::collections::BTreeMap<String, super::registry::ConfluentRegistryConfig>,
) -> Result<(), ConfigError> {
    if let SinkConfig::Fan(fan) = sink {
        for (i, child) in fan.sinks.iter_mut().enumerate() {
            resolve_sink_registry_refs(&format!("{path}.sinks[{i}]"), &mut child.sink, pool)?;
        }
        return Ok(());
    }

    let codec = match sink {
        SinkConfig::Kafka(kafka) => kafka.codec.as_mut(),
        SinkConfig::Http(http) => http.codec.as_mut(),
        _ => None,
    };
    let Some(binding) = codec.and_then(|codec| codec.binding_mut()) else {
        return Ok(());
    };
    let Some(name) = binding.registry_ref.clone() else {
        return Ok(());
    };
    let resolved = pool.get(&name).ok_or_else(|| {
        let known = if pool.is_empty() {
            "no [registries.*] entries are defined".to_string()
        } else {
            format!("known: {}", pool.keys().cloned().collect::<Vec<_>>().join(", "))
        };
        ConfigError::Invalid(format!(
            "{path}.codec.registry_ref = \"{name}\" does not match any [registries.*] entry ({known})"
        ))
    })?;
    binding.registry = Some(resolved.clone());
    // Clear the reference now that it is resolved, so the binding has exactly one
    // canonical shape downstream. Leaving both set would trip the "declares both an
    // inline table and registry_ref" check that runs right after this pass.
    binding.registry_ref = None;
    Ok(())
}

/// A deferred secret: `{ env = "VAR" }` or `{ file = "path" }`, and nothing else beside it.
enum SecretReference<'a> {
    Env(&'a str),
    File(&'a str),
}

fn as_secret_reference(value: &serde_json::Value) -> Option<SecretReference<'_>> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    if let Some(var) = obj.get("env").and_then(serde_json::Value::as_str) {
        return Some(SecretReference::Env(var));
    }
    obj.get("file")
        .and_then(serde_json::Value::as_str)
        .map(SecretReference::File)
}

/// Read a file a `{ file = … }` reference names: a secret, or a JSON Schema. One trailing
/// line break is dropped: `echo secret > file` and most
/// secret stores write one, and a password that ends in `\n` fails authentication with an
/// error that never mentions the newline.
fn read_secret_file(file: &Path, path: &str) -> Result<String, ConfigError> {
    let mut text = std::fs::read_to_string(file).map_err(|e| {
        ConfigError::Invalid(format!(
            "file '{}' referenced by '{path}' cannot be read: {e}",
            file.display()
        ))
    })?;
    if text.ends_with('\n') {
        text.pop();
        if text.ends_with('\r') {
            text.pop();
        }
    }
    Ok(text)
}

/// Recursively replace every deferred secret with its value: `{ env = "VAR" }` with `$VAR`,
/// `{ file = "path" }` with the file's contents, a relative path counting from the
/// directory of the config file.
///
/// Runs on the raw (already-migrated) document, so it applies uniformly to every
/// secret-bearing field — source passwords, sink tokens, state-backend URLs —
/// without each field needing its own deserializer. A table with operator-chosen keys is
/// never itself a reference: `tags = { env = "prod" }` is a tag. An unset variable or an
/// unreadable file is a hard error naming it and the config path, because silently
/// defaulting a credential to an empty string produces a far less debuggable failure at
/// connect time.
fn resolve_secret_references(
    value: &mut serde_json::Value,
    shape: &Shape,
    path: &str,
    base_dir: &Path,
) -> Result<(), ConfigError> {
    match as_secret_reference(value).filter(|_| !shape.is_map()) {
        Some(SecretReference::Env(var_name)) => {
            let resolved = std::env::var(var_name).map_err(|_| {
                ConfigError::Invalid(format!(
                    "environment variable '{var_name}' referenced by '{path}' is not set"
                ))
            })?;
            *value = serde_json::Value::String(resolved);
            return Ok(());
        }
        Some(SecretReference::File(file)) => {
            let resolved = read_secret_file(&base_dir.join(file), path)?;
            *value = serde_json::Value::String(resolved);
            return Ok(());
        }
        None => {}
    }
    // Reported here because serde would quote the value.
    if shape.is_secret() && !value.is_string() && !value.is_null() {
        return Err(literal_secret(path, ""));
    }

    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                resolve_secret_references(child, &shape.child(key), &child_path, base_dir)?;
            }
        }
        serde_json::Value::Array(items) => {
            let shape = shape.item();
            for (index, child) in items.iter_mut().enumerate() {
                resolve_secret_references(child, &shape, &format!("{path}[{index}]"), base_dir)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Stands where a credential would. Long enough for every key the sinks and masks check.
const OFFLINE_STAND_IN: &str = "offline-stand-in-for-a-secret-that-was-not-read";

/// Put [`OFFLINE_STAND_IN`] in place of every reference and every secret, following none.
pub(super) fn stand_in_for_secrets(document: &mut serde_json::Value) {
    fn walk(value: &mut serde_json::Value, shape: &Shape) {
        let reference = !shape.is_map() && as_secret_reference(value).is_some();
        if reference || (shape.is_secret() && !value.is_null()) {
            *value = serde_json::Value::String(OFFLINE_STAND_IN.to_string());
            return;
        }
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map.iter_mut() {
                    walk(child, &shape.child(key));
                }
            }
            serde_json::Value::Array(items) => {
                let shape = shape.item();
                for child in items {
                    walk(child, &shape);
                }
            }
            _ => {}
        }
    }
    walk(document, &Shape::root());
}

/// What a `SecretString` field serialises as; the round trip marks every secret's path.
const SECRET_PLACEHOLDER: &str = "[REDACTED]";

/// Refuse a secret written into the config file as a literal.
///
/// Which fields are secrets follows from the types, not from a list: every `SecretString`
/// re-serialises as [`SECRET_PLACEHOLDER`], so a path where the parsed config holds the
/// placeholder and the file holds a plain string is a credential pasted into the file. A
/// list of fields is a guard a new field silently escapes; this one it cannot.
///
/// One allowance: a state backend's `url` is typed as a secret because it *may* carry a
/// password, and `redis://cache:6379` carries none.
///
/// `state_shorthand` says the file wrote `[state.backend]`, which migration copies into
/// both stores: the error names the key the operator wrote, once.
fn reject_literal_secrets(
    file: &serde_json::Value,
    round_tripped: &serde_json::Value,
    state_shorthand: bool,
) -> Result<(), ConfigError> {
    let mut found = Vec::new();
    collect_literal_secrets(file, round_tripped, &mut Vec::new(), &mut found);
    if state_shorthand {
        for path in &mut found {
            for store in ["state.offset.backend.", "state.schema_history.backend."] {
                if let Some(rest) = path.strip_prefix(store) {
                    *path = format!("state.backend.{rest}");
                }
            }
        }
        let mut seen = std::collections::HashSet::new();
        found.retain(|path| seen.insert(path.clone()));
    }
    let Some(first) = found.first() else {
        return Ok(());
    };
    let others = match &found[1..] {
        [] => String::new(),
        others => format!(" Also: {}.", others.join(", ")),
    };
    Err(literal_secret(first, &others))
}

fn literal_secret(path: &str, others: &str) -> ConfigError {
    ConfigError::Invalid(format!(
        "{path} is a secret and must not be written into the config file: use \
         {{ env = \"VAR\" }} or {{ file = \"path\" }}. A literal is readable by anyone who \
         can read the file, its backups and the images it is baked into.{others}"
    ))
}

/// `segments` are the keys and labels from the root; a key with a dot in it is quoted when
/// rendered, so `properties."s3.secret-access-key"` stays one key.
fn collect_literal_secrets(
    file: &serde_json::Value,
    known: &serde_json::Value,
    segments: &mut Vec<String>,
    found: &mut Vec<String>,
) {
    match (file, known) {
        (serde_json::Value::String(value), serde_json::Value::String(marker))
            if marker == SECRET_PLACEHOLDER && !literal_allowed(segments, value) =>
        {
            found.push(segments.join("."));
        }
        (serde_json::Value::Object(file_map), serde_json::Value::Object(known_map)) => {
            for (key, file_child) in file_map {
                if let Some(known_child) = known_map.get(key) {
                    segments.push(if key.contains('.') {
                        format!("\"{key}\"")
                    } else {
                        key.clone()
                    });
                    collect_literal_secrets(file_child, known_child, segments, found);
                    segments.pop();
                }
            }
        }
        (serde_json::Value::Array(file_items), serde_json::Value::Array(known_items)) => {
            for (index, (file_item, known_item)) in file_items.iter().zip(known_items).enumerate() {
                // A named sink is reported by the name the operator gave it.
                let named = (segments.len() == 1 && segments[0] == "sinks")
                    .then(|| file_item.get("name").and_then(serde_json::Value::as_str))
                    .flatten();
                let saved = segments.pop();
                let label = match (&saved, named) {
                    (Some(parent), Some(name)) => format!("{parent}.{name}"),
                    (Some(parent), None) => format!("{parent}[{index}]"),
                    (None, _) => format!("[{index}]"),
                };
                segments.push(label);
                collect_literal_secrets(file_item, known_item, segments, found);
                segments.pop();
                segments.extend(saved);
            }
        }
        _ => {}
    }
}

/// The two places a secret-typed value may be literal, because it is only *sometimes* a
/// credential: a state backend's URL without a password in it, and an Iceberg catalog
/// property whose key is not a credential (`s3.endpoint`).
fn literal_allowed(segments: &[String], value: &str) -> bool {
    let last = segments.last().map(String::as_str).unwrap_or_default();
    if segments.first().is_some_and(|s| s == "state") && last == "url" {
        return url::Url::parse(value).is_ok_and(|url| url.password().is_none());
    }
    if segments.len() >= 2 && segments[segments.len() - 2] == "properties" {
        let key = last.trim_matches('"');
        return !crate::config::sink::iceberg_property_is_secret(key);
    }
    false
}

/// Apply CLI-level overrides to an already-loaded config.
///
/// # Errors
/// Returns an error before applying either override if the startup modes conflict.
pub fn apply_run_overrides(
    config: &mut AppConfig,
    state_dir: Option<std::path::PathBuf>,
    snapshot_tables: Vec<String>,
) -> Result<(), ConfigError> {
    validate_snapshot_mode(config, &snapshot_tables)?;
    if let Some(dir) = state_dir {
        config.state.offset.dir = dir.clone();
        config.state.schema_history.dir = dir;
    }
    if !snapshot_tables.is_empty() {
        config.snapshot_tables = snapshot_tables;
    }
    Ok(())
}

fn validate(config: &AppConfig) -> Result<(), ConfigError> {
    if config.api_version != AppConfig::SUPPORTED_API_VERSION {
        return Err(ConfigError::InvalidApiVersion(config.api_version.clone()));
    }

    validate_source_config(config)?;
    validate_debezium_json(config)?;
    validate_iceberg_typed_tables(config)?;

    // A dead-lettered transform failure advances the checkpoint past a row that reached no
    // sink. Without a target that is a log line and nothing else; the operator who asked
    // for it would find out at the next audit.
    if config.runtime.transform_error_policy
        == super::schema::RuntimeTransformErrorPolicy::DeadLetter
        && !config.dlq.enabled
    {
        return Err(ConfigError::Invalid(
            "runtime.transform_error_policy = \"dead_letter\" needs a dead-letter target: \
             set [dlq] enabled = true, or use \"halt\""
                .to_string(),
        ));
    }

    // State dir must be a non-empty path.
    if config.state.offset.dir.as_os_str().is_empty() {
        return Err(ConfigError::Invalid(
            "state.offset.dir must not be empty".to_string(),
        ));
    }

    if config.admin.timeout_ms == 0 {
        return Err(ConfigError::Invalid(
            "admin.timeout_ms must be > 0".to_string(),
        ));
    }

    if config.admin.metrics_rate_limit_rps == 0 {
        return Err(ConfigError::Invalid(
            "admin.metrics_rate_limit_rps must be > 0".to_string(),
        ));
    }

    if config.admin.metrics_rate_limit_burst == 0 {
        return Err(ConfigError::Invalid(
            "admin.metrics_rate_limit_burst must be > 0".to_string(),
        ));
    }

    if config.admin.metrics_rate_limit_burst < config.admin.metrics_rate_limit_rps {
        return Err(ConfigError::Invalid(
            "admin.metrics_rate_limit_burst must be >= admin.metrics_rate_limit_rps".to_string(),
        ));
    }

    if config.admin.readyz_rate_limit_rps == 0 {
        return Err(ConfigError::Invalid(
            "admin.readyz_rate_limit_rps must be > 0".to_string(),
        ));
    }

    if config.admin.readyz_rate_limit_burst == 0 {
        return Err(ConfigError::Invalid(
            "admin.readyz_rate_limit_burst must be > 0".to_string(),
        ));
    }

    if config.admin.readyz_rate_limit_burst < config.admin.readyz_rate_limit_rps {
        return Err(ConfigError::Invalid(
            "admin.readyz_rate_limit_burst must be >= admin.readyz_rate_limit_rps".to_string(),
        ));
    }

    if config.admin.status_rate_limit_rps == 0 {
        return Err(ConfigError::Invalid(
            "admin.status_rate_limit_rps must be > 0".to_string(),
        ));
    }

    if config.admin.status_rate_limit_burst == 0 {
        return Err(ConfigError::Invalid(
            "admin.status_rate_limit_burst must be > 0".to_string(),
        ));
    }

    if config.admin.status_rate_limit_burst < config.admin.status_rate_limit_rps {
        return Err(ConfigError::Invalid(
            "admin.status_rate_limit_burst must be >= admin.status_rate_limit_rps".to_string(),
        ));
    }

    if config.admin.enabled {
        let admin_addr: std::net::SocketAddr = config.admin.bind.parse().map_err(|e| {
            ConfigError::Invalid(format!("admin.bind must be a valid socket address: {e}"))
        })?;

        let has_manifest_auth = config.admin.token_manifest_file.is_some();

        if matches!(
            config.admin.probe_auth_mode,
            AdminProbeAuthMode::AllowUnauthenticatedLoopback
        ) && !admin_addr.ip().is_loopback()
        {
            return Err(ConfigError::Invalid(
                "admin.probe_auth_mode=allow_unauthenticated_loopback requires loopback admin.bind"
                    .to_string(),
            ));
        }

        for (key, token) in [
            ("admin.read_token", &config.admin.read_token),
            ("admin.write_token", &config.admin.write_token),
        ] {
            // An empty token would admit a request carrying `Authorization: Bearer `.
            if let Some(token) = token
                && token
                    .resolve()
                    .map_err(|e| ConfigError::Invalid(format!("{key}: {e}")))?
                    .trim()
                    .is_empty()
            {
                return Err(ConfigError::Invalid(format!(
                    "{key} resolves to an empty value"
                )));
            }
        }
        config
            .admin
            .audit_signing_key_bytes()
            .map_err(ConfigError::Invalid)?;
        config
            .admin
            .audit_ip_salt_bytes()
            .map_err(ConfigError::Invalid)?;

        if let Some(audit_log_file) = &config.admin.audit_log_file {
            if audit_log_file.as_os_str().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.audit_log_file must not be empty when configured".to_string(),
                ));
            }

            if audit_log_file.exists() && !audit_log_file.is_file() {
                return Err(ConfigError::Invalid(format!(
                    "admin.audit_log_file exists but is not a file: {}",
                    audit_log_file.display()
                )));
            }

            if let Some(parent) = audit_log_file.parent()
                && !parent.as_os_str().is_empty()
                && !parent.is_dir()
            {
                return Err(ConfigError::Invalid(format!(
                    "admin.audit_log_file parent directory does not exist: {}",
                    parent.display()
                )));
            }
        }

        if let Some(notification_log_file) = &config.admin.notification_log_file {
            if notification_log_file.as_os_str().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.notification_log_file must not be empty when configured".to_string(),
                ));
            }

            if notification_log_file.exists() && !notification_log_file.is_file() {
                return Err(ConfigError::Invalid(format!(
                    "admin.notification_log_file exists but is not a file: {}",
                    notification_log_file.display()
                )));
            }

            if let Some(parent) = notification_log_file.parent()
                && !parent.as_os_str().is_empty()
                && !parent.is_dir()
            {
                return Err(ConfigError::Invalid(format!(
                    "admin.notification_log_file parent directory does not exist: {}",
                    parent.display()
                )));
            }
        }

        if let Some(signal_ingress_file) = &config.admin.signal_ingress_file {
            if signal_ingress_file.as_os_str().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.signal_ingress_file must not be empty when configured".to_string(),
                ));
            }

            if signal_ingress_file.exists() && !signal_ingress_file.is_file() {
                return Err(ConfigError::Invalid(format!(
                    "admin.signal_ingress_file exists but is not a file: {}",
                    signal_ingress_file.display()
                )));
            }

            if let Some(parent) = signal_ingress_file.parent()
                && !parent.as_os_str().is_empty()
                && !parent.is_dir()
            {
                return Err(ConfigError::Invalid(format!(
                    "admin.signal_ingress_file parent directory does not exist: {}",
                    parent.display()
                )));
            }
        }

        if let Some(notification_kafka) = &config.admin.notification_kafka {
            notification_kafka
                .validate()
                .map_err(ConfigError::Invalid)?;
        }

        if let Some(signal_ingress_kafka) = &config.admin.signal_ingress_kafka {
            signal_ingress_kafka
                .validate()
                .map_err(ConfigError::Invalid)?;
        }

        if (config.admin.write_token.is_some() || has_manifest_auth)
            && config.admin.notification_log_file.is_none()
            && config.admin.notification_kafka.is_none()
        {
            return Err(ConfigError::Invalid(
                "admin.notification_log_file or admin.notification_kafka is required when write-capable admin signaling is enabled"
                    .to_string(),
            ));
        }

        if let Some(manifest_file) = &config.admin.token_manifest_file {
            if config.admin.token_manifest_max_staleness_ms.is_none() {
                return Err(ConfigError::Invalid(
                        "admin.token_manifest_max_staleness_ms is required when admin.token_manifest_file is configured"
                            .to_string(),
                    ));
            }
            if manifest_file.as_os_str().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.token_manifest_file must not be empty when configured".to_string(),
                ));
            }
            if !manifest_file.is_file() {
                return Err(ConfigError::Invalid(format!(
                    "admin.token_manifest_file does not exist or is not a file: {}",
                    manifest_file.display()
                )));
            }
            let trusted_keys = token_manifest_policy::parse_trusted_manifest_keys(
                &config.admin.token_manifest_trusted_public_keys_hex,
            )
            .map_err(ConfigError::Invalid)?;
            let manifest =
                token_manifest_policy::load_signed_token_manifest(manifest_file, &trusted_keys)
                    .map_err(ConfigError::Invalid)?;
            if !token_manifest_policy::has_write_scope(&manifest.tokens) {
                return Err(ConfigError::Invalid(
                    "admin.token_manifest_file must contain at least one token with write scope"
                        .to_string(),
                ));
            }
        }

        if !config
            .admin
            .token_manifest_trusted_public_keys_hex
            .is_empty()
            && config.admin.token_manifest_file.is_none()
        {
            return Err(ConfigError::Invalid(
                "admin.token_manifest_trusted_public_keys_hex requires admin.token_manifest_file"
                    .to_string(),
            ));
        }

        if config.admin.token_manifest_refresh_ms == 0 {
            return Err(ConfigError::Invalid(
                "admin.token_manifest_refresh_ms must be > 0".to_string(),
            ));
        }

        for proxy_ip in &config.admin.trusted_proxy_ips {
            if proxy_ip.trim().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.trusted_proxy_ips entries must not be empty".to_string(),
                ));
            }

            if proxy_ip.parse::<std::net::IpAddr>().is_err() {
                return Err(ConfigError::Invalid(format!(
                    "admin.trusted_proxy_ips contains invalid IP address '{proxy_ip}'"
                )));
            }
        }

        if let Some(max_staleness_ms) = config.admin.token_manifest_max_staleness_ms {
            if max_staleness_ms == 0 {
                return Err(ConfigError::Invalid(
                    "admin.token_manifest_max_staleness_ms must be > 0 when configured".to_string(),
                ));
            }

            if config.admin.token_manifest_file.is_none() {
                return Err(ConfigError::Invalid(
                    "admin.token_manifest_max_staleness_ms requires admin.token_manifest_file"
                        .to_string(),
                ));
            }
        }

        if !admin_addr.ip().is_loopback() {
            if config.admin.read_token.is_none() && !has_manifest_auth {
                return Err(ConfigError::Invalid(
                    "admin.read_token or admin.token_manifest_file is required when admin.bind is non-loopback"
                        .to_string(),
                ));
            }
            if config.admin.write_token.is_none() && !has_manifest_auth {
                return Err(ConfigError::Invalid(
                    "admin.write_token or admin.token_manifest_file is required when admin.bind is non-loopback"
                        .to_string(),
                ));
            }
            if config.admin.tls.is_none() {
                return Err(ConfigError::Invalid(
                    "admin.tls is required when admin.bind is non-loopback".to_string(),
                ));
            }
        }

        if let Some(tls) = &config.admin.tls {
            if tls.cert_file.as_os_str().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.tls.cert_file must not be empty".to_string(),
                ));
            }
            if tls.key_file.as_os_str().is_empty() {
                return Err(ConfigError::Invalid(
                    "admin.tls.key_file must not be empty".to_string(),
                ));
            }
            if !tls.cert_file.is_file() {
                return Err(ConfigError::Invalid(format!(
                    "admin.tls.cert_file does not exist or is not a file: {}",
                    tls.cert_file.display()
                )));
            }
            if !tls.key_file.is_file() {
                return Err(ConfigError::Invalid(format!(
                    "admin.tls.key_file does not exist or is not a file: {}",
                    tls.key_file.display()
                )));
            }

            if tls.require_client_cert && tls.client_ca_file.is_none() {
                return Err(ConfigError::Invalid(
                    "admin.tls.client_ca_file is required when admin.tls.require_client_cert=true"
                        .to_string(),
                ));
            }

            if let Some(ca_file) = &tls.client_ca_file {
                if ca_file.as_os_str().is_empty() {
                    return Err(ConfigError::Invalid(
                        "admin.tls.client_ca_file must not be empty when configured".to_string(),
                    ));
                }
                if !ca_file.is_file() {
                    return Err(ConfigError::Invalid(format!(
                        "admin.tls.client_ca_file does not exist or is not a file: {}",
                        ca_file.display()
                    )));
                }
            }
        }
    }

    validate_sink_config("sink", &config.sink)?;
    for named in &config.sinks {
        validate_sink_config(&format!("sinks.{}", named.name), &named.sink)?;
    }

    config.dlq.validate().map_err(ConfigError::Invalid)?;

    validate_delivery_contract(config)?;

    for backend in [
        &config.state.offset.backend,
        &config.state.schema_history.backend,
    ] {
        match backend {
            StateBackend::LocalFs => Ok(()),
            StateBackend::KafkaTopic(kafka_state) => kafka_state.validate(),
            StateBackend::Redis(redis) => redis.validate(),
            StateBackend::Postgresql(pg) => pg.validate(),
        }
        .map_err(ConfigError::Invalid)?;
    }

    for rule in &config.pipeline.transforms {
        rule.validate().map_err(ConfigError::Invalid)?;
    }

    config.runtime.validate().map_err(ConfigError::Invalid)?;

    config
        .pipeline
        .transform_runtime
        .validate()
        .map_err(ConfigError::Invalid)?;

    config
        .observability
        .validate()
        .map_err(ConfigError::Invalid)?;

    if let Some(incremental) = config.incremental_snapshot.as_ref() {
        incremental.validate().map_err(ConfigError::Invalid)?;
    }

    if let Some(lineage) = config.lineage.as_ref() {
        lineage.validate().map_err(ConfigError::Invalid)?;
    }

    super::pipeline::resolve_routes(&config.pipeline.routes, &config.sinks)?;

    validate_snapshot_mode(config, &config.snapshot_tables)
}

fn validate_snapshot_mode(config: &AppConfig, blocking: &[String]) -> Result<(), ConfigError> {
    // Even an idle incremental driver owns startup and may resume a checkpoint.
    if config.incremental_snapshot.is_some() && !blocking.is_empty() {
        return Err(ConfigError::Invalid(
            "choose exactly one snapshot mode. Remove [incremental_snapshot] for blocking startup or remove snapshot_tables and --snapshot-table for incremental or on-demand snapshots."
                .to_string(),
        ));
    }

    Ok(())
}

/// Every sink an event can reach, labelled the way the operator wrote it.
///
/// `[[sinks]]` entries are routing destinations, not documentation: a `[[pipeline.routes]]`
/// entry sends real change events to one, so a contract checked only against `[sink]` is
/// checked against a sink the events may never reach.
fn routed_sinks(config: &AppConfig) -> Vec<(String, &SinkConfig)> {
    std::iter::once(("sink".to_string(), &config.sink))
        .chain(
            config
                .sinks
                .iter()
                .map(|named| (format!("sinks.{}", named.name), &named.sink)),
        )
        .collect()
}

/// Every sink that talks to a destination: [`routed_sinks`], with each fan-out replaced by
/// its children.
fn leaf_sinks(config: &AppConfig) -> Vec<(String, &SinkConfig)> {
    routed_sinks(config)
        .into_iter()
        .flat_map(|(path, sink)| match sink {
            SinkConfig::Fan(fan) => fan
                .sinks
                .iter()
                .enumerate()
                .map(|(i, child)| (format!("{path}.sinks[{i}]"), &child.sink))
                .collect(),
            _ => vec![(path, sink)],
        })
        .collect()
}

/// How a sink reaches `effectively_once`, if it can at all.
///
/// # Why a mechanism rather than a pair of booleans
///
/// `sink.kafka` in **idempotent** mode and `sink.snowflake` both answer "idempotent
/// delivery, no transactional barrier" — the same pair — yet one reaches the contract and
/// the other does not. Snowflake's guarantee comes from a destination-side offset token
/// rather than a transaction this process opens, and no combination of those flags
/// separates them. Asking *which mechanism* does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EffectivelyOnceMechanism {
    /// The batch's records and its checkpoint commit in one Kafka transaction.
    ///
    /// Requires the checkpoint to live in Kafka on the same cluster, and requires this to
    /// be the **only** such sink in the pipeline.
    KafkaTransaction,

    /// A destination-side position the sink advances before `flush` returns — Snowflake's
    /// channel offset token, the marker in each Iceberg snapshot — so a replayed batch is
    /// filtered at the destination rather than duplicated.
    DestinationOffsetToken,
}

fn effectively_once_mechanism(sink: &SinkConfig) -> Option<EffectivelyOnceMechanism> {
    match sink {
        SinkConfig::Kafka(kafka) => matches!(
            kafka.delivery_mode,
            super::schema::KafkaDeliveryMode::Transactional
        )
        .then_some(EffectivelyOnceMechanism::KafkaTransaction),
        SinkConfig::Snowflake(_) | SinkConfig::Iceberg(_) => {
            Some(EffectivelyOnceMechanism::DestinationOffsetToken)
        }
        // Fan-out is excluded even when every child is transactional: the children are
        // erased to `BoxedSink`, so no child's producer is reachable and no transaction can
        // span them. `BuiltSink::transaction_handle` returns `None` for that reason, and a
        // `None` handle checkpoints through a second producer, outside the transaction.
        _ => None,
    }
}

fn validate_delivery_contract(config: &AppConfig) -> Result<(), ConfigError> {
    let routed = routed_sinks(config);

    // Checked for every sink, not only the default one: `delivery_mode` is a statement
    // about the contract, and a named sink or fan-out child in transactional mode under
    // `at_least_once` opens a transaction nothing ever couples a checkpoint to.
    for (path, sink) in leaf_sinks(config) {
        if let SinkConfig::Kafka(kafka) = sink
            && matches!(
                kafka.delivery_mode,
                super::schema::KafkaDeliveryMode::Transactional
            )
            && config.delivery_contract != DeliveryContract::EffectivelyOnce
        {
            let in_fan_out = !routed.iter().any(|(routed_path, _)| *routed_path == path);
            return Err(ConfigError::Invalid(if in_fan_out {
                format!(
                    "{path}.delivery_mode=\"transactional\" is not supported inside a \
                     fan-out: no transaction spans its children. Use \
                     \"at_least_once_idempotent\""
                )
            } else {
                format!(
                    "delivery_contract must be \"effectively_once\" when \
                     {path}.delivery_mode=\"transactional\""
                )
            }));
        }
    }

    validate_durability_waits_fit_the_flush_timeout(config)?;

    if config.delivery_contract != DeliveryContract::EffectivelyOnce {
        return Ok(());
    }

    // The position is written inside the sink's transaction; holding it back would commit
    // the records without it, and a crash would then replay what a `read_committed`
    // consumer already has.
    if let Some(interval_ms) = config.runtime.checkpoint_interval_ms
        && interval_ms > 0
    {
        return Err(ConfigError::Invalid(format!(
            "runtime.checkpoint_interval_ms={interval_ms} cannot be used with \
             delivery_contract=\"effectively_once\": the checkpoint is written with every \
             batch, in the Kafka transaction or right after the destination committed it. \
             Remove it, or set 0"
        )));
    }

    // Every sink the events reach has to carry the guarantee, because the contract is a
    // property of the pipeline rather than of whichever sink happens to be listed first.
    //
    // The transactional sinks are collected *with* their config rather than by name, so the
    // cluster check below reads the one it already has instead of looking it up again — a
    // second lookup that can only fail by construction is a panic waiting for a refactor to
    // make it reachable.
    let mut kafka_transaction_sinks: Vec<(&str, &super::sink::KafkaSinkConfig)> = Vec::new();
    for (path, sink) in &routed {
        match (effectively_once_mechanism(sink), sink) {
            (Some(EffectivelyOnceMechanism::KafkaTransaction), SinkConfig::Kafka(kafka)) => {
                kafka_transaction_sinks.push((path.as_str(), kafka));
            }
            (Some(EffectivelyOnceMechanism::KafkaTransaction), _) => {
                // Unreachable by construction — only a Kafka sink yields this mechanism —
                // and treated as "no mechanism" rather than asserted, so a future sink that
                // gains a transaction is rejected until this arm is taught about it.
                return Err(ConfigError::Invalid(format!(
                    "delivery_contract='effectively_once': {path} reports a Kafka transaction \
                     but is not a Kafka sink; this is a bug in rustcdc, please report it"
                )));
            }
            (Some(EffectivelyOnceMechanism::DestinationOffsetToken), _) => {}
            (None, _) => {
                return Err(ConfigError::Invalid(format!(
                    "delivery_contract='effectively_once' is incompatible with \
                     {path}.type='{}'. Reaching it needs either a Kafka sink with \
                     delivery_mode=\"transactional\", so the records and the checkpoint \
                     commit in one transaction, or a sink that records its position at the \
                     destination (snowflake, iceberg). Either change that sink, or set \
                     delivery_contract=\"at_least_once\".",
                    sink_name(sink)
                )));
            }
        }
    }

    // Two transactions are not one. `BuiltRouter::transaction_handle` yields `None` when a
    // second transactional sink exists, and a `None` handle writes the checkpoint through
    // a separate producer — outside either transaction, which is precisely the window this
    // contract is chosen to close. Refusing is the only honest answer; picking one of the
    // two silently leaves the other's records uncoupled.
    if kafka_transaction_sinks.len() > 1 {
        return Err(ConfigError::Invalid(format!(
            "delivery_contract='effectively_once' allows at most one transactional Kafka \
             sink, but {} are configured ({}). One Kafka transaction cannot span two \
             producers, so the checkpoint could only ever be written inside one of them \
             and the other's records would commit separately. Route through a single \
             transactional sink, or set delivery_contract=\"at_least_once\".",
            kafka_transaction_sinks.len(),
            kafka_transaction_sinks
                .iter()
                .map(|(path, _)| *path)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    // Only the Kafka mechanism constrains the state backend. A pipeline reaching the
    // contract purely through destination-side offset tokens needs no Kafka at all, which
    // is why this is not a blanket requirement of the contract.
    if let Some((path, kafka)) = kafka_transaction_sinks.first() {
        validate_effectively_once_state_backend(path, kafka, config)?;
    }

    Ok(())
}

/// `effectively_once` is only exactly-once end to end when the checkpoint is written
/// inside the sink's Kafka transaction, and that is only possible when the checkpoint
/// lives in Kafka on the same cluster.
///
/// Rejecting the alternatives is the point. Any other state backend is a second durability
/// domain, so the batch and the position that describes it commit separately and a crash
/// between them replays the batch — the exact window this contract is chosen to avoid.
/// Requiring the backend turns a caveat an operator has to read into a configuration they
/// cannot express.
///
/// `path` names the transactional sink the way the operator wrote it, because it is not
/// necessarily `[sink]` — a `[[sinks]]` entry can be the one carrying the
/// transaction.
fn validate_effectively_once_state_backend(
    path: &str,
    sink: &super::sink::KafkaSinkConfig,
    config: &AppConfig,
) -> Result<(), ConfigError> {
    let super::state::StateBackend::KafkaTopic(state) = &config.state.offset.backend else {
        return Err(ConfigError::Invalid(format!(
            "delivery_contract='effectively_once' requires state.offset.backend=\"kafka_topic\", \
             but it is \"{}\". End-to-end exactly-once needs the checkpoint written inside the \
             sink's Kafka transaction, so the checkpoint has to live in Kafka; any other backend \
             commits the position separately from the data and a crash between the two replays \
             the batch. Either move the checkpoint to a compacted Kafka topic on the same \
             cluster, or set delivery_contract=\"at_least_once\".",
            state_backend_label(&config.state.offset.backend)
        )));
    };

    // A Kafka transaction cannot span two clusters. Compared as normalised sets because
    // broker lists are routinely written in a different order or with different spacing
    // for the same cluster, and rejecting that would be a false alarm.
    let sink_brokers: std::collections::BTreeSet<String> =
        sink.normalized_brokers().into_iter().collect();
    let state_brokers: std::collections::BTreeSet<String> =
        state.normalized_brokers().into_iter().collect();

    if sink_brokers != state_brokers {
        return Err(ConfigError::Invalid(format!(
            "delivery_contract='effectively_once' requires the transactional sink and the \
             checkpoint topic to be on the same Kafka cluster, because one transaction cannot \
             span two. {path}.brokers is '{}' and state.offset.backend.kafka_topic.brokers is \
             '{}'.",
            sink.brokers, state.brokers
        )));
    }

    Ok(())
}

fn state_backend_label(backend: &super::state::StateBackend) -> &'static str {
    match backend {
        super::state::StateBackend::LocalFs => "local_fs",
        super::state::StateBackend::KafkaTopic(_) => "kafka_topic",
        super::state::StateBackend::Redis(_) => "redis",
        super::state::StateBackend::Postgresql(_) => "postgresql",
    }
}

/// A sink's durability wait must finish inside the runtime's flush timeout.
///
/// `runtime.sink_flush_timeout_ms` wraps `sink.flush()` in a `tokio::time::timeout`. When it fires
/// first the flush future is **dropped mid-wait**, after the records have been sent; the run loop
/// then retries the batch, and the records go to the destination twice.
fn validate_durability_waits_fit_the_flush_timeout(config: &AppConfig) -> Result<(), ConfigError> {
    /// Headroom for the send itself plus one round trip.
    const SLACK_MS: u64 = 5_000;

    let flush_timeout = config.runtime.sink_flush_timeout_ms;
    for (path, sink) in leaf_sinks(config) {
        let (key, wait) = match sink {
            SinkConfig::Snowflake(snowflake) => ("commit_timeout_ms", snowflake.commit_timeout_ms),
            SinkConfig::Zerobus(zerobus) => ("ack_timeout_ms", zerobus.ack_timeout_ms),
            _ => continue,
        };

        if wait + SLACK_MS > flush_timeout {
            return Err(ConfigError::Invalid(format!(
                "{path}.{key} ({wait}) must be at least {SLACK_MS} ms below \
                 runtime.sink_flush_timeout_ms ({flush_timeout}), which wraps the whole \
                 flush. Otherwise the runtime cancels the durability wait mid-flight — the \
                 records are already sent, the batch is retried, and a bound the caller \
                 abandons is not a bound. Raise runtime.sink_flush_timeout_ms to at least {}.",
                wait + SLACK_MS
            )));
        }
    }
    Ok(())
}

fn sink_name(sink: &SinkConfig) -> &'static str {
    match sink {
        SinkConfig::Stdout(_) => "stdout",
        SinkConfig::FileJsonl(_) => "file_jsonl",
        SinkConfig::Http(_) => "http",
        SinkConfig::Kafka(_) => "kafka",
        SinkConfig::Iceberg(_) => "iceberg",
        SinkConfig::Snowflake(_) => "snowflake",
        SinkConfig::Zerobus(_) => "zerobus",
        SinkConfig::Fan(_) => "fan_out",
    }
}

/// Validate one sink and, for fan-out, every child underneath it.
///
/// `path` names the sink the way the operator wrote it — `sink`, `sinks.warehouse`,
/// `sink.sinks[1]` — so an error points at the block to edit rather than at "the Kafka
/// sink" when three of them are configured.
fn validate_sink_config(path: &str, sink: &SinkConfig) -> Result<(), ConfigError> {
    let relabel = |e: String| ConfigError::Invalid(relabel_sink_error(path, e));

    match sink {
        SinkConfig::Fan(fan) => {
            validate_fan_sink_config(path, fan)?;
            for (i, child) in fan.sinks.iter().enumerate() {
                validate_sink_config(&format!("{path}.sinks[{i}]"), &child.sink)?;
            }
        }
        SinkConfig::Kafka(kafka) => kafka.validate().map_err(relabel)?,
        SinkConfig::Iceberg(iceberg) => iceberg.validate().map_err(relabel)?,
        SinkConfig::Http(http) => http.validate().map_err(relabel)?,
        SinkConfig::Snowflake(snowflake) => snowflake.validate().map_err(relabel)?,
        SinkConfig::Zerobus(zerobus) => zerobus.validate().map_err(relabel)?,
        SinkConfig::Stdout(_) | SinkConfig::FileJsonl(_) => {}
    }

    validate_sink_codec(path, sink)
}

/// Re-point a sink error written for the default `[sink]` block at the sink it came from.
///
/// The per-sink `validate()` methods spell their own paths (`sink.kafka.topic`), which is
/// right for the default sink and wrong for every other one. Rewriting the prefix here
/// keeps one message per rule instead of threading a path argument through every
/// validator — and leaves a message that names no path alone.
fn relabel_sink_error(path: &str, error: String) -> String {
    if path == "sink" {
        return error;
    }
    for kind in ["kafka", "iceberg", "http", "snowflake", "zerobus"] {
        if let Some(rest) = error.strip_prefix(&format!("sink.{kind}.")) {
            return format!("{path}.{kind}.{rest}");
        }
    }
    format!("{path}: {error}")
}

fn validate_sink_codec(path: &str, sink: &SinkConfig) -> Result<(), ConfigError> {
    match sink {
        SinkConfig::Fan(fan) => {
            for (i, child) in fan.sinks.iter().enumerate() {
                validate_sink_codec(&format!("{path}.sinks[{i}]"), &child.sink)?;
            }
            Ok(())
        }
        _ => {
            let codec = match sink {
                SinkConfig::Kafka(kafka) => kafka.codec.as_ref(),
                SinkConfig::Http(http) => http.codec.as_ref(),
                _ => None,
            };
            match codec {
                Some(codec) => codec
                    .validate()
                    .map_err(|e| ConfigError::Invalid(format!("{path}.codec: {e}"))),
                None => Ok(()),
            }
        }
    }
}

fn validate_fan_sink_config(
    path: &str,
    fan: &super::schema::FanSinkConfig,
) -> Result<(), ConfigError> {
    if fan.sinks.is_empty() {
        return Err(ConfigError::Invalid(format!(
            "{path}.sinks must contain at least one child sink"
        )));
    }
    for (i, child) in fan.sinks.iter().enumerate() {
        if matches!(child.sink, SinkConfig::Fan(_)) {
            return Err(ConfigError::Invalid(format!(
                "{path}.sinks[{i}]: nested fan-out sinks are not supported"
            )));
        }
    }
    Ok(())
}

pub(crate) fn validate_http_sink_url_policy(url: &str) -> Result<(), ConfigError> {
    let parsed = reqwest::Url::parse(url)
        .map_err(|e| ConfigError::Invalid(format!("sink.http.url must be a valid URL: {e}")))?;

    // A credential in the URL is readable by anyone holding a *read*-scoped admin
    // token: `/status` returns the config snapshot, and a URL is not a `SecretString`,
    // so no amount of redaction downstream is guaranteed to catch it. Rejecting it here
    // means the credential never enters the process in a form that can leak.
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ConfigError::Invalid(
            "sink.http.url must not embed credentials. A userinfo component travels \
             into every config snapshot, log line and diagnostic that touches the URL, \
             and it is readable by any holder of a read-scoped admin token. Use \
             [sink.http.headers] with an `authorization` entry, or `bearer_token`."
                .to_string(),
        ));
    }

    match parsed.scheme() {
        "https" => Ok(()),
        "http" => {
            if crate::config::net::is_loopback(&parsed) {
                Ok(())
            } else {
                Err(ConfigError::Invalid(
                    "sink.http.url must use https except for localhost loopback testing"
                        .to_string(),
                ))
            }
        }
        other => Err(ConfigError::Invalid(format!(
            "sink.http.url scheme must be https (or http on localhost); found '{other}'"
        ))),
    }
}

#[cfg(test)]
#[path = "loader_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "loader_sink_tests.rs"]
mod sink_tests;

#[cfg(test)]
#[path = "loader_source_tests.rs"]
mod source_tests;

#[cfg(test)]
#[path = "loader_admin_tests.rs"]
mod admin_tests;

#[cfg(test)]
#[path = "loader_secret_tests.rs"]
mod secret_tests;

#[cfg(test)]
#[path = "loader_lineage_tests.rs"]
pub(crate) mod lineage_tests;
