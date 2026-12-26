//! What kind of value a setting takes, read from the generated configuration schema.
//!
//! The loader needs it before serde has a type to go by: to read an environment variable as
//! the type of its setting, to tell a secret reference from a free-form table with a key
//! named `env`, and to report a malformed secret without quoting it.

use std::sync::LazyLock;

use serde_json::Value;

const SECRET: &str = "#/definitions/SecretString";

static SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    // The unit test below fails if the embedded schema does not parse.
    serde_json::from_slice(super::CONFIG_SCHEMA).unwrap_or_default()
});

/// The schemas a setting may match. Empty for a setting the schema does not know.
#[derive(Clone)]
pub(super) struct Shape(Vec<&'static Value>);

impl Shape {
    pub(super) fn root() -> Self {
        Self::of(&SCHEMA)
    }

    fn of(node: &'static Value) -> Self {
        let mut variants = Vec::new();
        expand(node, &mut variants);
        Self(variants)
    }

    fn collect(nodes: impl Iterator<Item = &'static Value>) -> Self {
        let mut variants = Vec::new();
        nodes.for_each(|node| expand(node, &mut variants));
        Self(variants)
    }

    pub(super) fn child(&self, key: &str) -> Self {
        Self::collect(self.0.iter().filter_map(|node| {
            node.get("properties")
                .and_then(|properties| properties.get(key))
                .or_else(|| node.get("additionalProperties"))
        }))
    }

    pub(super) fn item(&self) -> Self {
        Self::collect(self.0.iter().filter_map(|node| node.get("items")))
    }

    /// The setting at a dotted path.
    pub(super) fn at(path: &str) -> Self {
        path.split('.')
            .fold(Self::root(), |shape, key| shape.child(key))
    }

    /// Whether the schema has this setting at all.
    pub(super) fn is_known(&self) -> bool {
        !self.0.is_empty()
    }

    /// A table whose keys the operator chooses.
    pub(super) fn is_map(&self) -> bool {
        self.0.iter().any(|node| {
            node.get("additionalProperties")
                .is_some_and(|values| values != &Value::Bool(false))
        })
    }

    pub(super) fn is_secret(&self) -> bool {
        self.0.iter().any(|node| is_secret(node))
    }

    /// Whether the setting takes text and nothing else.
    pub(super) fn takes_text(&self) -> bool {
        let is_text = |node: &Value| {
            is_secret(node)
                || node["type"] == "string"
                || node["const"].is_string()
                || node["enum"]
                    .as_array()
                    .is_some_and(|values| values.iter().all(|v| v.is_string() || v.is_null()))
        };
        let mut variants = self
            .0
            .iter()
            .filter(|node| node["type"] != "null")
            .peekable();
        variants.peek().is_some() && variants.all(|node| is_text(node))
    }
}

fn is_secret(node: &Value) -> bool {
    node["$ref"] == SECRET
}

/// Follow references and unions down to the schemas that describe a value.
fn expand(node: &'static Value, variants: &mut Vec<&'static Value>) {
    if is_secret(node) {
        variants.push(node);
        return;
    }
    if let Some(name) = node["$ref"]
        .as_str()
        .and_then(|reference| reference.strip_prefix("#/definitions/"))
    {
        expand(&SCHEMA["definitions"][name], variants);
    }
    for union in ["anyOf", "oneOf", "allOf"] {
        for variant in node[union].as_array().into_iter().flatten() {
            expand(variant, variants);
        }
    }
    let describes = |key: &str| node.get(key).is_some();
    if [
        "type",
        "enum",
        "const",
        "properties",
        "additionalProperties",
    ]
    .into_iter()
    .any(describes)
    {
        variants.push(node);
    }
}

#[cfg(test)]
mod tests {
    use super::Shape;

    #[test]
    fn a_setting_has_the_shape_the_schema_gives_it() {
        for text in [
            "source.postgres.password",
            "source.postgres.database",
            "source.database",
            "source.type",
            "sink.url",
            "sink.headers.x-tenant",
            "state.offset.backend.redis.url",
        ] {
            assert!(Shape::at(text).takes_text(), "{text}");
        }
        for other in [
            "source.postgres.port",
            "source.postgres.table_include_list",
            "source.require_primary",
            "sink.headers",
            "sink.catalog.rest",
            "state.backend",
            "not.a.setting",
        ] {
            assert!(!Shape::at(other).takes_text(), "{other}");
        }
        assert!(Shape::at("source.password").is_secret());
        assert!(!Shape::at("source.user").is_secret());
        assert!(Shape::at("state.offset.backend.redis.url").is_secret());
        assert!(Shape::at("sinks").item().child("headers").is_map());
        assert!(Shape::at("lineage.tags").is_map());
        for table in [
            "source.postgres",
            "sink",
            "source.password",
            "not.a.setting",
        ] {
            assert!(!Shape::at(table).is_map(), "{table}");
        }
    }
}
