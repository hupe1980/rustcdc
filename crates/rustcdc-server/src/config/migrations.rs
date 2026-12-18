use crate::error::ConfigError;

pub fn load_and_migrate_value(
    mut raw: serde_json::Value,
    target_version: &str,
) -> Result<serde_json::Value, ConfigError> {
    let current_version = config_api_version(&raw)?;

    // Accept v1alpha1 as the legacy name for v1 — bump the tag only.
    if current_version == "v1alpha1"
        && let Some(v) = raw.get_mut("api_version")
    {
        *v = serde_json::Value::String("v1".to_string());
    }

    let current_version = config_api_version(&raw)?;
    if current_version != target_version {
        return Err(ConfigError::InvalidApiVersion(current_version));
    }

    // Apply structural normalization (idempotent; handles legacy sub-table syntax).
    raw = normalize(raw)?;
    Ok(raw)
}

/// Normalize v1 config structure (idempotent):
///
/// 1. **Source**: flatten `source.<kind>.*` sub-tables into `source.*` with `type = "<kind>"`.
/// 2. **Sink**: reject removed sink types (`avro`, `otel`).
/// 3. **State**: split flat `[state]` (dir/backend) into `[state.offset]` + `[state.schema_history]`.
fn normalize(mut raw: serde_json::Value) -> Result<serde_json::Value, ConfigError> {
    raw = normalize_source(raw)?;
    normalize_sink(&raw)?;
    // Hoisting a root array could overwrite an entire masking policy.
    for (key, replacement) in [
        ("transforms", "[[pipeline.transforms]]"),
        ("transform_runtime", "[pipeline.transform_runtime]"),
        ("format", "the codec for each sink"),
    ] {
        if raw.get(key).is_some() {
            return Err(ConfigError::Invalid(format!(
                "top-level {key} was removed. Use {replacement}"
            )));
        }
    }
    raw = normalize_state(raw)?;
    Ok(raw)
}

fn normalize_source(mut raw: serde_json::Value) -> Result<serde_json::Value, ConfigError> {
    let source = raw
        .get("source")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();

    // Already in flat format — nothing to do.
    if source.contains_key("type") {
        return Ok(raw);
    }

    let source_sub_keys: Vec<&str> = ["postgres", "mysql", "mariadb", "sqlserver", "mssql"]
        .iter()
        .filter(|&&k| source.contains_key(k))
        .copied()
        .collect();

    if source_sub_keys.len() > 1 {
        return Err(ConfigError::Invalid(
            "exactly one source block must be configured".to_string(),
        ));
    }

    if let Some(&sub_key) = source_sub_keys.first() {
        let canonical_type = if sub_key == "mssql" {
            "sqlserver"
        } else {
            sub_key
        };

        if source.contains_key("kind") {
            return Err(ConfigError::Invalid(format!(
                "remove source.kind. The [source.{sub_key}] table already selects the driver"
            )));
        }
        // A stray table filter would disappear when flattening, broadening capture.
        if let Some(key) = source
            .keys()
            .find(|k| *k != sub_key && *k != "require_primary")
        {
            return Err(ConfigError::Invalid(format!(
                "unrecognised key source.{key}. Put driver settings under [source.{sub_key}]"
            )));
        }
        let mut new_source = source[sub_key]
            .as_object()
            .cloned()
            .ok_or_else(|| ConfigError::Invalid(format!("source.{sub_key} must be a table")))?;
        if new_source.contains_key("type") {
            return Err(ConfigError::Invalid(format!(
                "source.{sub_key}.type conflicts with the driver selected by [source.{sub_key}]"
            )));
        }
        new_source.insert("type".into(), canonical_type.into());
        if let Some(rp) = source.get("require_primary") {
            if new_source.contains_key("require_primary") {
                return Err(ConfigError::Invalid(format!(
                    "set require_primary only once, under [source] or [source.{sub_key}]"
                )));
            }
            new_source.insert("require_primary".into(), rp.clone());
        }
        raw["source"] = serde_json::Value::Object(new_source);
    }
    Ok(raw)
}

fn normalize_sink(raw: &serde_json::Value) -> Result<(), ConfigError> {
    let sink_type = raw
        .get("sink")
        .and_then(|v| v.as_object())
        .and_then(|o| o.get("type"))
        .and_then(|t| t.as_str())
        .map(str::to_string);

    if sink_type.as_deref() == Some("avro") {
        return Err(ConfigError::Invalid(
            "sink type='avro' is no longer supported. \
             Use type='file_jsonl' or type='iceberg' for file output, or \
             type='kafka' with [sink.kafka.codec] type='avro_confluent' for Confluent Avro."
                .to_string(),
        ));
    }

    if sink_type.as_deref() == Some("otel") {
        return Err(ConfigError::Invalid(
            "sink type='otel' is no longer supported. \
             Configure OpenTelemetry export via [observability.otlp_endpoint]."
                .to_string(),
        ));
    }

    Ok(())
}

/// Split the legacy flat `[state]` table into `state.offset` / `state.schema_history`.
///
/// Rejects any other key under the flat shape. This function rebuilds the table from
/// `dir` and `backend` alone, so anything else would be **discarded in silence** — a
/// `snapshot_tables` key indented one table too far would parse cleanly and do nothing,
/// invisible to the loader's unknown-key guard because the migration had already removed it.
fn normalize_state(mut raw: serde_json::Value) -> Result<serde_json::Value, ConfigError> {
    if let Some(obj) = raw.as_object_mut() {
        // Only split if state is a flat object (has dir/backend at the top level).
        let needs_split = obj
            .get("state")
            .and_then(|s| s.as_object())
            .map(|s| s.contains_key("dir") || s.contains_key("backend"))
            .unwrap_or(false);

        if needs_split {
            // `needs_split` proved this is an object, but returning an error costs
            // nothing and keeps the function total.
            let Some(state) = obj.remove("state") else {
                return Ok(raw);
            };

            let mut stray: Vec<String> = state
                .as_object()
                .into_iter()
                .flat_map(|map| map.keys())
                .filter(|key| key.as_str() != "dir" && key.as_str() != "backend")
                .cloned()
                .collect();
            if !stray.is_empty() {
                stray.sort();
                return Err(ConfigError::Invalid(format!(
                    "unrecognised key(s) under [state]: {}. The flat [state] table \
                     accepts only `dir` and `backend`; anything else was previously \
                     dropped without a word. If you meant a top-level setting, move it \
                     above the [state] header.",
                    stray.join(", ")
                )));
            }

            let dir = state
                .get("dir")
                .cloned()
                .unwrap_or_else(|| serde_json::json!("./state"));
            let backend = state.get("backend").cloned();

            let mut offset_map = serde_json::Map::new();
            offset_map.insert("dir".to_string(), dir.clone());
            if let Some(b) = &backend {
                offset_map.insert("backend".to_string(), b.clone());
            }

            let mut schema_history_map = serde_json::Map::new();
            schema_history_map.insert("dir".to_string(), dir);
            if let Some(b) = backend {
                schema_history_map.insert("backend".to_string(), b);
            }

            let mut new_state = serde_json::Map::new();
            new_state.insert("offset".to_string(), serde_json::Value::Object(offset_map));
            new_state.insert(
                "schema_history".to_string(),
                serde_json::Value::Object(schema_history_map),
            );
            obj.insert("state".to_string(), serde_json::Value::Object(new_state));
        }
    }
    Ok(raw)
}

fn config_api_version(raw: &serde_json::Value) -> Result<String, ConfigError> {
    raw.get("api_version")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            ConfigError::Invalid(
                "api_version must be present and a string in configuration root".to_string(),
            )
        })
}
