//! Generate only in tests. Production embeds the reviewed schema and needs no generator.
use super::AppConfig;
use serde_json::{Value, json};

const FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/schema/config.json");

// Draft 7 checks additionalProperties against the keys in the same object.
// Put the discriminator, flattened fields and payload together before closing it.
fn merge_fields(target: &mut Value, fields: &Value) {
    if let Some(properties) = fields["properties"].as_object() {
        target["properties"]
            .as_object_mut()
            .unwrap()
            .extend(properties.clone());
    }
    if let Some(required) = fields["required"].as_array() {
        let keys = target
            .as_object_mut()
            .unwrap()
            .entry("required")
            .or_insert(json!([]));
        keys.as_array_mut().unwrap().extend(required.clone());
    }
}

fn prepare(node: &mut Value, defs: &Value) {
    match node {
        Value::Array(values) => values.iter_mut().for_each(|v| prepare(v, defs)),
        Value::Object(object) => {
            object.remove("default");
            if object.contains_key("properties") && object.contains_key("oneOf") {
                let mut common = json!({});
                for key in ["properties", "required"] {
                    if let Some(value) = object.remove(key) {
                        common[key] = value;
                    }
                }
                for variant in object["oneOf"].as_array_mut().unwrap() {
                    merge_fields(variant, &common);
                }
            }
            if object.contains_key("properties") && object.contains_key("allOf") {
                let refs = object.remove("allOf").unwrap();
                let name = refs[0]["$ref"]
                    .as_str()
                    .unwrap()
                    .strip_prefix("#/definitions/")
                    .unwrap();
                assert_eq!(refs.as_array().unwrap().len(), 1);
                merge_fields(node, &defs[name]);
            }
            // Taplo 0.10 recurses indefinitely when completing a described allOf
            // reference. With one branch anyOf has identical validation semantics.
            if let Some(branches) = node.as_object_mut().unwrap().remove("allOf") {
                assert_eq!(branches.as_array().unwrap().len(), 1);
                assert!(node.get("anyOf").is_none());
                node["anyOf"] = branches;
            }
            if node["type"] == "object"
                && node.get("oneOf").is_none()
                && node.get("additionalProperties").is_none()
            {
                node["additionalProperties"] = false.into();
            }
            for (key, child) in node.as_object_mut().unwrap() {
                if matches!(key.as_str(), "properties" | "definitions") {
                    for schema in child.as_object_mut().unwrap().values_mut() {
                        prepare(schema, defs);
                    }
                } else {
                    prepare(child, defs);
                }
            }
        }
        _ => {}
    }
}

fn generate() -> String {
    let schema = schemars::generate::SchemaSettings::draft07()
        .into_generator()
        .into_root_schema_for::<AppConfig>();
    let mut root = serde_json::to_value(schema).unwrap();
    root["title"] = json!("rustcdc v1 configuration");
    root["description"] = json!(
        "All connectors. Run rustcdc validate-config for build features and cross-field policies, then doctor pipeline for live checks."
    );
    root["properties"]["api_version"]["const"] = json!(AppConfig::SUPPORTED_API_VERSION);
    let defs = &mut root["definitions"];
    defs["SecretString"] = json!({
        "description":"Reference an environment variable or a file. Never store a literal secret.",
        "oneOf":[
            {"type":"object","properties":{"env":{"type":"string","minLength":1}},"required":["env"]},
            {"type":"object","properties":{"file":{"type":"string","minLength":1}},"required":["file"]}
        ]
    });
    let expanded = defs["StateConfig"].take();
    defs["StateConfig"] = json!({"anyOf":[expanded,{"$ref":"#/definitions/OffsetStoreConfig"}]});
    let raw = defs.clone();
    prepare(&mut root, &raw);

    // normalize_source accepts both [source] with type and [source.<driver>].
    let source = &mut root["definitions"]["SourceConfig"];
    let variants = source["oneOf"].as_array_mut().unwrap();
    for mut body in variants.clone() {
        let kind = body["properties"]
            .as_object_mut()
            .unwrap()
            .remove("type")
            .unwrap();
        let name = kind["const"].as_str().unwrap();
        body["required"]
            .as_array_mut()
            .unwrap()
            .retain(|v| v != "type");
        let primary = body["properties"]["require_primary"].clone();
        for name in std::iter::once(name).chain((name == "sqlserver").then_some("mssql")) {
            variants.push(json!({"type":"object","properties":{"require_primary":primary,(name):body},
                "required":[name],"additionalProperties":false,
                "not":{"required":["require_primary"],"properties":{(name):{"required":["require_primary"]}}}}));
        }
    }
    serde_json::to_string_pretty(&root).unwrap() + "\n"
}

#[test]
#[ignore = "explicitly refresh the checked-in editor schema"]
fn regenerate_editor_schema() {
    std::fs::write(FILE, generate()).unwrap();
}

#[test]
fn editor_schema_matches_loader() {
    let generated = generate();
    assert!(
        std::fs::read_to_string(FILE).as_deref().ok() == Some(generated.as_str()),
        "run cargo test -p rustcdc-server --lib --all-features regenerate_editor_schema -- --ignored"
    );
}
