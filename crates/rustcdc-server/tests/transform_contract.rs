//! What a configured transform rule does to real events, driven from TOML through
//! `TransformPipeline` as `rustcdc run` drives it.

use rustcdc::core::{BeforeImage, Event, Operation, SourceMetadata};
use rustcdc_server::config::schema::{PipelineConfig, TransformRuntimeConfig};
use rustcdc_server::pipeline::transform::TransformPipeline;
use serde_json::{Value, json};

fn rules_from(toml_source: &str) -> TransformPipeline {
    let mut document: toml::Table = toml::from_str(toml_source).expect("valid TOML");
    let pipeline: PipelineConfig = document
        .remove("pipeline")
        .expect("a [pipeline] table")
        .try_into()
        .expect("a valid pipeline configuration");
    for rule in &pipeline.transforms {
        rule.validate().expect("the loader accepts the rule");
    }
    TransformPipeline::from_config(TransformRuntimeConfig::default(), pipeline.transforms)
        .expect("the rules compile")
}

fn event(table: &str, op: Operation) -> Event {
    Event::builder(table, op)
        .schema("public")
        .source(SourceMetadata::new("postgres", "0/1", 1))
        .ts(1)
        .primary_key(["id"])
        .build()
}

fn customer(op: Operation) -> Event {
    let row = json!({"id": "1", "email": "alice@example.com"});
    let mut event = event("customers", op);
    match op {
        Operation::Delete => event.before = BeforeImage::full(row),
        Operation::Truncate => {}
        _ => event.after = Some(row),
    }
    event
}

async fn kept(pipeline: &TransformPipeline, event: Event) -> Event {
    pipeline
        .apply(&event)
        .await
        .expect("the rules accept the event")
        .expect("the event is kept")
        .into_owned()
}

/// The masking example in the published docs, exactly as a reader copies it.
fn published_example() -> TransformPipeline {
    let page = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../site/content/docs/concepts.md"),
    )
    .expect("concepts.md");
    let block = page
        .split("```toml\n")
        .skip(1)
        .filter_map(|rest| rest.split("```").next())
        .find(|block| block.contains("redact-email"))
        .expect("the redact-email example");
    rules_from(block)
}

#[tokio::test]
async fn the_published_masking_example_masks_every_operation() {
    let pipeline = published_example();
    for op in [
        Operation::Insert,
        Operation::Update,
        Operation::Read,
        Operation::Delete,
        Operation::Truncate,
    ] {
        let out = kept(&pipeline, customer(op)).await;
        let sent = serde_json::to_string(&out).expect("serialises");
        assert!(!sent.contains("alice@example.com"), "{op} leaked: {sent}");
    }
}

#[tokio::test]
async fn when_and_filter_match_tables_by_the_same_glob_as_routes() {
    for (pattern, keeps_customers) in [
        ("public.customers", true),
        ("public.cust*", true),
        ("customers", true),
        ("PUBLIC.Customers", true),
        ("billing.customers", false),
        ("orders", false),
    ] {
        let filter = rules_from(&format!(
            "[[pipeline.transforms]]\nname = \"f\"\n[[pipeline.transforms.actions]]\n\
             type = \"filter\"\ninclude_tables = [\"{pattern}\"]\n"
        ));
        let arrived = customer(Operation::Insert);
        let out = filter.apply(&arrived).await.expect("filter");
        assert_eq!(out.is_some(), keeps_customers, "filter {pattern}");

        let when = rules_from(&format!(
            "[[pipeline.transforms]]\nname = \"w\"\n[pipeline.transforms.when]\n\
             tables = [\"{pattern}\"]\n[[pipeline.transforms.actions]]\ntype = \"route\"\n\
             table = \"hit\"\n"
        ));
        let out = kept(&when, customer(Operation::Insert)).await;
        assert_eq!(out.table == "hit", keeps_customers, "when {pattern}");
    }
}

#[tokio::test]
async fn a_when_or_filter_pattern_that_never_matches_is_reported() {
    let pipeline = rules_from(
        r#"
        [[pipeline.transforms]]
        name = "keep"
          [[pipeline.transforms.actions]]
          type = "filter"
          include_tables = ["public.customers", "public.typo"]

        [[pipeline.transforms]]
        name = "send_on"
          [pipeline.transforms.when]
          tables = ["public.custmers"]
          [[pipeline.transforms.actions]]
          type = "route"
          table = "elsewhere"

        [[pipeline.transforms]]
        name = "deletes_only"
          [pipeline.transforms.when]
          tables = ["public.customers"]
          ops = ["delete"]
          [[pipeline.transforms.actions]]
          type = "route"
          table = "gone"
        "#,
    );
    kept(&pipeline, customer(Operation::Insert)).await;

    let mut reported: Vec<(String, String, String)> = pipeline
        .unmatched_rules()
        .into_iter()
        .map(|rule| (rule.transform, rule.kind, rule.rule))
        .collect();
    reported.sort();
    let entry = |a: &str, b: &str, c: &str| (a.to_string(), b.to_string(), c.to_string());
    assert_eq!(
        reported,
        [
            entry("deletes_only/when", "when", "ops = delete"),
            entry("keep/filter", "filter", "include_tables = public.typo"),
            entry("send_on/when", "when", "tables = public.custmers"),
        ]
    );
}

#[tokio::test]
async fn renaming_a_key_column_renames_the_key() {
    let pipeline = rules_from(
        r#"
        [[pipeline.transforms]]
        name = "rename"
          [[pipeline.transforms.actions]]
          type = "field_mapping"
          rename = [["id", "customer_id"]]
          strict = true
        "#,
    );
    for op in [
        Operation::Insert,
        Operation::Update,
        Operation::Read,
        Operation::Delete,
    ] {
        let out = kept(&pipeline, customer(op)).await;
        assert_eq!(
            out.primary_key_values(),
            Some(json!({"customer_id": "1"})),
            "{op}"
        );
    }
    // A pre-image that holds only the key is complete for what it is.
    let mut delete = event("customers", Operation::Delete);
    delete.before = BeforeImage::key_only(json!({"id": "1"}));
    let out = kept(&pipeline, delete).await;
    assert_eq!(out.primary_key_values(), Some(json!({"customer_id": "1"})));
}

#[tokio::test]
async fn a_rule_that_destroys_the_key_is_refused_by_name() {
    for action in [
        "type = \"field_mapping\"\nremove = [\"id\"]",
        "type = \"mask\"\nrules = { id = { type = \"redact\" } }",
        "type = \"mask\"\nrules = { id = { type = \"null\" } }",
        "type = \"mask\"\nrules = { id = { type = \"truncate\", keep = 1 } }",
    ] {
        let pipeline = rules_from(&format!(
            "[[pipeline.transforms]]\nname = \"breaks_key\"\n\
             [[pipeline.transforms.actions]]\n{action}\n"
        ));
        for op in [Operation::Insert, Operation::Read, Operation::Delete] {
            let error = pipeline
                .apply(&customer(op))
                .await
                .expect_err("the key no longer identifies the row");
            let text = error.to_string();
            assert!(text.contains("breaks_key"), "{action} {op}: {text}");
            assert!(!text.contains("alice@"), "an error may not carry the row");
        }
    }
}

#[tokio::test]
async fn row_shaping_actions_leave_events_without_a_row_alone() {
    for action in [
        "type = \"metadata_projection\"\nfields = [\"table\"]",
        "type = \"key_shaping\"",
        "type = \"unwrap\"\nfield = \"doc\"",
        "type = \"flatten\"\nfield = \"doc\"",
        "type = \"field_mapping\"\nrename = [[\"doc\", \"d\"]]\nstrict = true",
    ] {
        let pipeline = rules_from(&format!(
            "[[pipeline.transforms]]\nname = \"shape\"\n\
             [[pipeline.transforms.actions]]\n{action}\n"
        ));

        let mut delete = event("orders", Operation::Delete);
        delete.before = BeforeImage::key_only(json!({"id": "1"}));
        assert_eq!(kept(&pipeline, delete.clone()).await, delete, "{action}");

        let truncate = event("orders", Operation::Truncate);
        assert_eq!(
            kept(&pipeline, truncate.clone()).await,
            truncate,
            "{action}"
        );

        let mut ddl = event("orders", Operation::SchemaChange);
        ddl.primary_key = None;
        ddl.after = Some(json!({"statement": "ALTER TABLE orders ADD x int"}));
        let out = kept(&pipeline, ddl).await;
        assert_eq!(
            out.after.as_ref().and_then(|after| after.get("statement")),
            Some(&json!("ALTER TABLE orders ADD x int")),
            "{action}"
        );
    }
}

/// The connectors deliver a `json`/`jsonb` column as its text.
#[tokio::test]
async fn unwrap_and_flatten_read_a_json_column_as_connectors_deliver_it() {
    let row = json!({"id": "1", "doc": "{\"id\": \"1\", \"city\": \"Bern\"}"});
    for (action, expected) in [
        ("unwrap", json!({"id": "1", "city": "Bern"})),
        ("flatten", json!({"id": "1", "city": "Bern"})),
    ] {
        let pipeline = rules_from(&format!(
            "[[pipeline.transforms]]\nname = \"shape\"\n\
             [[pipeline.transforms.actions]]\ntype = \"{action}\"\nfield = \"doc\"\n"
        ));
        let mut insert = event("orders", Operation::Insert);
        insert.after = Some(row.clone());
        let out = kept(&pipeline, insert).await;
        assert_eq!(out.after, Some(expected.clone()), "{action}");

        // A delete with a full pre-image must address the row the insert created.
        let mut delete = event("orders", Operation::Delete);
        delete.before = BeforeImage::full(row.clone());
        let out = kept(&pipeline, delete).await;
        assert_eq!(out.before.row(), Some(&expected), "{action} delete");
    }
}

#[tokio::test]
async fn flatten_keeps_an_unavailable_column_unavailable() {
    let pipeline = rules_from(
        "[[pipeline.transforms]]\nname = \"shape\"\n\
         [[pipeline.transforms.actions]]\ntype = \"flatten\"\nfield = \"doc\"\n",
    );
    let mut update = event("orders", Operation::Update);
    update.after = Some(json!({"id": "1"}));
    update.unavailable_columns = vec!["doc".into()];
    let out = kept(&pipeline, update).await;
    assert_eq!(out.unavailable_columns, ["doc"]);
}

#[tokio::test]
async fn copying_an_unavailable_column_leaves_the_copy_unavailable() {
    let pipeline = rules_from(
        r#"
        [[pipeline.transforms]]
        name = "move_body"
          [[pipeline.transforms.actions]]
          type = "field_mapping"
          copy = [["body", "body_v2"]]
          remove = ["body"]
          strict = true
        "#,
    );
    let mut update = event("posts", Operation::Update);
    update.after = Some(json!({"id": "1", "title": "t"}));
    update.unavailable_columns = vec!["body".into()];
    let out = kept(&pipeline, update).await;

    assert_eq!(out.unavailable_columns, ["body_v2"]);
    assert!(
        out.row_writes().unwrap().any(|write| write.is_partial()),
        "a sink told to replace the row would write NULL over body_v2: {:?}",
        out.after
    );
}

#[tokio::test]
async fn a_wildcard_mask_covers_elements_that_are_objects() {
    let pipeline = rules_from(
        r#"
        [[pipeline.transforms]]
        name = "redact"
          [[pipeline.transforms.actions]]
          type = "mask"
          rules = { "contacts.*" = { type = "redact" } }
        "#,
    );
    let mut insert = event("people", Operation::Insert);
    insert.after = Some(json!({
        "id": "1",
        "contacts": ["bob@example.com", {"email": "alice@example.com"}, ["carol@example.com"]]
    }));
    let out = kept(&pipeline, insert).await;
    assert_eq!(
        out.after.as_ref().map(|after| &after["contacts"]),
        Some(&Value::from(vec!["***", "***", "***"]))
    );
}
