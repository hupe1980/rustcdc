use std::path::PathBuf;

use serde_json::json;

use super::*;

/// Appears in every example row, so a report that quotes a row is caught.
const SENTINEL: &str = "4111-1111-1111-1111";

struct Files {
    dir: tempfile::TempDir,
}

impl Files {
    fn new(config: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("cdc.toml"),
            format!("api_version = \"v1\"\n{config}"),
        )
        .expect("config");
        Self { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn run(&self, tests: &str) -> Report {
        std::fs::write(self.path("cases.toml"), tests).expect("tests");
        let report = run(&self.path("cdc.toml"), &self.path("cases.toml"));
        let shown = format!(
            "{}{}",
            render(&report),
            serde_json::to_string(&report).expect("json")
        );
        assert!(!shown.contains(SENTINEL), "a value was printed: {shown}");
        report
    }
}

fn problems(report: &Report) -> Vec<String> {
    report
        .tests
        .iter()
        .flat_map(|test| &test.problems)
        .map(|problem| format!("{}: {}", problem.at, problem.message))
        .collect()
}

const ROUTED: &str = r#"
[[pipeline.transforms]]
name = "pii"
when = { tables = ["public.customers"] }
[[pipeline.transforms.actions]]
type = "mask"
rules = { card = { type = "hmac_sha256", key = { env = "RUSTCDC_TEST_KEY_THAT_IS_NOT_SET" } } }

[[pipeline.routes]]
table_pattern = "public.audit_*"
sink = "archive"

[[pipeline.routes]]
table_pattern = "public.*"
sink = "warehouse"

[sink]
type = "stdout"

[[sinks]]
name = "archive"
type = "file_jsonl"
path = "/nonexistent/archive.jsonl"

[[sinks]]
name = "warehouse"
type = "http"
url = "https://warehouse.invalid/events"
headers = { Authorization = { file = "/nonexistent/token" } }
"#;

/// A customer row, and `expect` as the lines of its only expectation.
fn customer(expect: &str) -> String {
    format!(
        r#"
[[tests]]
name = "customer"
event = {{ table = "public.customers", op = "insert", primary_key = ["id"], after = {{ id = 7, card = "{SENTINEL}", note = "hi" }} }}
[[tests.expect]]
{expect}
"#
    )
}

/// Neither the variable, the token file nor the archive's directory exists: the run passes,
/// so none of them was looked at.
#[test]
fn a_masked_and_routed_row_passes_without_any_secret() {
    let files = Files::new(ROUTED);
    let report = files.run(&customer(
        "sink = \"sinks.warehouse\"\ntable = \"public.customers\"\nop = \"insert\"\n\
         primary_key = [\"id\"]\nafter = { id = 7, note = \"hi\" }\nmasked = [\"card\"]\n\
         exact = true",
    ));
    assert_eq!(report.outcome, Outcome::Pass, "{}", render(&report));
    assert_eq!(
        report.tests[0].rules,
        [AppliedRule {
            chain: "pipeline".into(),
            rule: "pii".into()
        }]
    );
    assert!(!files.path("archive.jsonl").exists());
}

#[test]
fn a_missing_mask_is_a_mismatch_that_names_the_column() {
    let unmasked = ROUTED.replace("[\"public.customers\"]", "[\"public.customer\"]");
    let report =
        Files::new(&unmasked).run(&customer("sink = \"sinks.warehouse\"\nmasked = [\"card\"]"));
    assert_eq!(report.outcome, Outcome::Mismatch);
    assert_eq!(
        problems(&report),
        ["sinks.warehouse: after.card carries the raw value of 'card'"]
    );
    assert!(report.tests[0].rules.is_empty(), "no rule applied");
}

/// A copy under another name, inside a longer text or nested, is still the value.
#[test]
fn a_masked_value_is_found_under_any_name() {
    let raw = json!(SENTINEL);
    for arrived in [
        json!(SENTINEL),
        json!(format!("card {SENTINEL}")),
        json!({"nested": [SENTINEL]}),
        json!(format!("{{\"card\":\"{SENTINEL}\"}}")),
    ] {
        assert!(holds(&arrived, &raw), "{arrived}");
    }
    assert!(holds(&json!("7"), &json!(7)), "a number as text");
    assert!(!holds(&json!("page 17"), &json!(7)), "a coincidence");
}

#[test]
fn a_wrong_destination_is_a_mismatch_that_names_both() {
    let report = Files::new(ROUTED).run(&customer("sink = \"sinks.archive\""));
    assert_eq!(report.outcome, Outcome::Mismatch);
    assert_eq!(
        problems(&report),
        ["pipeline: expected at sinks.archive, arrives at sinks.warehouse"]
    );
}

#[test]
fn every_kind_of_difference_is_reported_without_its_value() {
    let report = Files::new(ROUTED).run(&customer(
        "sink = \"sinks.warehouse\"\ntable = \"public.people\"\nop = \"update\"\n\
         primary_key = [\"card\"]\nafter = { note = \"bye\", gone = 1 }\n\
         before = { id = 7 }\npresent = [\"email\"]\nabsent = [\"note\"]\n\
         null = [\"note\"]\nunavailable = [\"note\"]\nexact = true",
    ));
    let mut problems = problems(&report);
    problems.sort();
    assert_eq!(
        problems,
        [
            "sinks.warehouse: after.gone does not arrive",
            "sinks.warehouse: after.note arrives with another value",
            "sinks.warehouse: after.note does not arrive as null",
            "sinks.warehouse: after.note is not marked unavailable",
            "sinks.warehouse: before.id does not arrive",
            "sinks.warehouse: column 'card' arrives and is not expected",
            "sinks.warehouse: column 'email' does not arrive",
            "sinks.warehouse: column 'id' arrives and is not expected",
            "sinks.warehouse: column 'note' arrives",
            "sinks.warehouse: expected operation 'update', arrives as 'insert'",
            "sinks.warehouse: expected primary key [\"card\"], arrives with [\"id\"]",
            "sinks.warehouse: expected table 'public.people', arrives as 'public.customers'",
        ]
    );
}

const FAN_OUT: &str = r#"
[sink]
type = "fan_out"
[[sink.sinks]]
type = "stdout"
[[sink.sinks]]
type = "stdout"
[[sink.sinks.transforms]]
name = "orders_only"
[[sink.sinks.transforms.actions]]
type = "filter"
include_tables = ["orders"]
"#;

#[test]
fn a_fan_out_child_applies_its_own_rules() {
    let report = Files::new(FAN_OUT).run(
        r#"
[[tests]]
name = "order"
event = { table = "public.orders", op = "delete", primary_key = ["id"], before_key = { id = 1 } }
expect = [{ sink = "sink.sinks[0]", before = { id = 1 } }, { sink = "sink.sinks[1]" }]

[[tests]]
name = "customer"
event = { table = "public.customers", op = "insert", primary_key = ["id"], after = { id = 1 } }
expect = [{ sink = "sink.sinks[0]" }]
"#,
    );
    assert_eq!(report.outcome, Outcome::Pass, "{}", render(&report));
}

/// JSON tells an explicit null from a column that was not sent; so does the check.
#[test]
fn null_and_unavailable_are_different() {
    let files = Files::new("[sink]\ntype = \"stdout\"");
    let run = |expect: &str| {
        std::fs::write(
            files.path("cases.json"),
            format!(
                r#"{{"tests": [{{"name": "partial", "event": {{"table": "public.docs",
                "op": "update", "primary_key": ["id"], "after": {{"id": 1, "title": null}},
                "unavailable": ["body"]}}, "expect": [{{"sink": "sink", {expect}}}]}}]}}"#
            ),
        )
        .expect("tests");
        run(&files.path("cdc.toml"), &files.path("cases.json")).outcome
    };
    assert_eq!(
        run(r#""null": ["title"], "unavailable": ["body"], "absent": ["body"]"#),
        Outcome::Pass
    );
    assert_eq!(run(r#""null": ["body"]"#), Outcome::Mismatch);
    assert_eq!(run(r#""unavailable": ["title"]"#), Outcome::Mismatch);
}

const DROP_ALL: &str = r#"
[sink]
type = "stdout"
[[pipeline.transforms]]
name = "none"
[[pipeline.transforms.actions]]
type = "filter"
include_tables = ["nothing"]
"#;

#[test]
fn a_dropped_event_is_expected_in_words() {
    let event = r#"event = { table = "public.t", op = "insert", after = { id = 1 } }"#;
    let files = Files::new(DROP_ALL);
    let outcome = |rest: &str| {
        files
            .run(&format!("[[tests]]\nname = \"t\"\n{event}\n{rest}"))
            .outcome
    };
    assert_eq!(outcome("dropped = true"), Outcome::Pass);
    assert_eq!(outcome("expect = [{ sink = \"sink\" }]"), Outcome::Mismatch);
    assert_eq!(outcome(""), Outcome::Invalid);
    assert_eq!(
        outcome("dropped = true\nexpect = [{ sink = \"sink\" }]"),
        Outcome::Invalid
    );
}

/// The module does not exist, and the outcome is not about that.
#[test]
fn a_webassembly_stage_is_unsupported_and_never_loaded() {
    let report = Files::new(
        "[sink]\ntype = \"stdout\"\n[pipeline.transform_runtime]\nmode = \"wasm\"\n\
         wasm = { module_path = \"/nonexistent/module.wasm\" }",
    )
    .run(&customer("sink = \"sink\""));
    assert_eq!(report.outcome, Outcome::Unsupported);
    assert!(report.tests.is_empty());
}

#[test]
fn what_cannot_be_used_is_invalid() {
    let valid = customer("sink = \"sinks.warehouse\"");
    let files = Files::new(ROUTED);
    for (tests, why) in [
        (String::new(), "no tests"),
        ("tests = []".to_string(), "empty list"),
        (valid.replace("name =", "nmae ="), "misspelt key"),
        (
            valid.replace("op = \"insert\"", "op = \"upsert\""),
            "operation",
        ),
        (
            valid.replace("sink =", "masked = [\"iban\"]\nsink ="),
            "no such value",
        ),
        (valid.replace("after =", "before ="), "insert without a row"),
        (format!("{valid}{SENTINEL}"), "syntax error"),
        (
            valid.replace(
                "id = 7",
                &format!("id = {}7{}", "[".repeat(10_000), "]".repeat(10_000)),
            ),
            "nested",
        ),
        (valid.repeat(MAX_TESTS + 1), "too many tests"),
        (
            format!("{valid}#{}", "x".repeat(MAX_FILE_BYTES as usize)),
            "too large",
        ),
    ] {
        assert_eq!(files.run(&tests).outcome, Outcome::Invalid, "{why}");
    }
    for (config, why) in [
        (ROUTED.replace("tables =", "table ="), "unknown key"),
        (
            ROUTED.replace("sink = \"archive\"", "sink = \"nowhere\""),
            "unknown sink",
        ),
        (
            ROUTED.replace("rules = { card", "rulez = { card"),
            "broken rule",
        ),
    ] {
        assert_eq!(
            Files::new(&config).run(&valid).outcome,
            Outcome::Invalid,
            "{why}"
        );
    }
    assert_eq!(
        files.run(&valid).outcome,
        Outcome::Pass,
        "the next valid run"
    );
}

#[test]
fn a_run_over_too_many_destinations_is_refused_before_it_starts() {
    let children = "[[sink.sinks]]\ntype = \"stdout\"\n".repeat(11);
    let tests = "[[tests]]\nname = \"t\"\nevent = { table = \"t\", op = \"insert\", after = { id \
                 = 1 } }\ndropped = true\n"
        .repeat(MAX_TESTS);
    let report = Files::new(&format!("[sink]\ntype = \"fan_out\"\n{children}")).run(&tests);
    assert_eq!(report.outcome, Outcome::Invalid);
    assert!(report.tests.is_empty());
}

#[test]
fn two_runs_give_the_same_report() {
    let files = Files::new(ROUTED);
    let tests = customer("sink = \"sinks.archive\"");
    assert_eq!(render(&files.run(&tests)), render(&files.run(&tests)));
}

/// What the offline check says arrives is what the batch loop writes.
#[tokio::test]
async fn the_check_agrees_with_the_batch_loop() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = |name: &str| dir.path().join(name).display().to_string();
    let body = format!(
        r#"
[[pipeline.transforms]]
name = "pii"
when = {{ tables = ["customers"] }}
[[pipeline.transforms.actions]]
type = "mask"
rules = {{ card = {{ type = "redact" }} }}
[[pipeline.transforms.actions]]
type = "route"
table = "people"

[[pipeline.transforms]]
name = "no_debug"
[[pipeline.transforms.actions]]
type = "filter"
include_tables = ["people", "orders"]

[[pipeline.routes]]
table_pattern = "public.people"
sink = "people"

[[pipeline.routes]]
table_pattern = "public.*"
sink = "rest"

[sink]
type = "file_jsonl"
path = "{default}"

[[sinks]]
name = "people"
type = "fan_out"
[[sinks.sinks]]
type = "file_jsonl"
path = "{first}"
[[sinks.sinks]]
type = "file_jsonl"
path = "{second}"
[[sinks.sinks.transforms]]
name = "no_deletes"
[[sinks.sinks.transforms.actions]]
type = "filter"
exclude_ops = ["delete"]

[[sinks]]
name = "rest"
type = "file_jsonl"
path = "{rest}"
"#,
        default = path("default"),
        first = path("first"),
        second = path("second"),
        rest = path("rest"),
    );
    let destinations = [
        ("sink", "default"),
        ("sinks.people.sinks[0]", "first"),
        ("sinks.people.sinks[1]", "second"),
        ("sinks.rest", "rest"),
    ];
    let row = |id: i64| json!({"id": id, "card": SENTINEL});
    let event = |table: &str, op, id: i64| {
        let (schema, table) = table.split_once('.').expect("schema.table");
        let mut event = Event::builder(table, op)
            .source(SourceMetadata::new("test", format!("0/{id}"), 1))
            .ts(1)
            .schema(schema)
            .primary_key(["id"])
            .build();
        match op {
            Operation::Delete => {
                event.before = BeforeImage::KeyOnly {
                    key: json!({"id": id}),
                }
            }
            _ => event.after = Some(row(id)),
        }
        if op == Operation::Update {
            event.unavailable_columns = vec!["bio".into()];
        }
        event
    };
    let events = vec![
        event("public.customers", Operation::Insert, 1),
        event("public.customers", Operation::Update, 2),
        event("public.customers", Operation::Delete, 3),
        event("public.debug", Operation::Insert, 4),
        event("public.orders", Operation::Insert, 5),
        event("other.orders", Operation::Insert, 6),
    ];

    let config = crate::lineage::test_config(&body);
    let built = crate::pipeline::binding::build_router(&config)
        .await
        .expect("router");
    let mut router = built.router;
    let pipeline =
        crate::pipeline::transform::TransformPipeline::for_run(&config, built.child_chains)
            .expect("pipeline");
    crate::runtime::batch::process_batch_events(
        &mut router,
        events.clone(),
        &pipeline,
        1,
        100,
        16,
        5_000,
        5_000,
        None,
    )
    .await
    .expect("delivered");

    let files = Files::new(&body);
    let plan = offline::load(&files.path("cdc.toml"))
        .map_err(|error| invalid(error.to_string()))
        .and_then(|config| Plan::compile(&config))
        .unwrap_or_else(|fault| panic!("{}", fault.message));
    let mut offline: std::collections::BTreeMap<String, Vec<Value>> = Default::default();
    for event in events {
        for arrived in plan
            .deliver(event, &mut Vec::new())
            .unwrap_or_else(|problem| panic!("{}", problem.message))
        {
            offline
                .entry(arrived.sink)
                .or_default()
                .push(serde_json::to_value(arrived.event).expect("event"));
        }
    }

    for (sink, file) in destinations {
        let written: Vec<Value> = std::fs::read_to_string(path(file))
            .expect("written")
            .lines()
            .map(|line| serde_json::from_str(line).expect("line"))
            .collect();
        assert!(!written.is_empty(), "{sink} is exercised");
        assert_eq!(offline.remove(sink).unwrap_or_default(), written, "{sink}");
    }
    assert!(offline.is_empty(), "no destination the run does not have");
}

/// The demo's tests and the guide's example, as a reader would run them.
#[test]
fn the_published_examples_pass() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let demo = run(&root.join("demo/cdc.toml"), &root.join("demo/tests.toml"));
    assert_eq!(demo.outcome, Outcome::Pass, "{}", render(&demo));

    let guide = std::fs::read_to_string(root.join("site/content/docs/transforms.md"))
        .expect("the transforms guide");
    let example = guide
        .split("```")
        .find(|block| block.starts_with("toml\n# tests.toml"))
        .expect("the example")
        .trim_start_matches("toml\n");
    let config = ROUTED.replace(
        "[[pipeline.routes]]\ntable_pattern = \"public.audit_*\"",
        "[[pipeline.transforms]]\nname = \"no_audit\"\nwhen = { tables = [\"public.audit_*\"] }\n\
         [[pipeline.transforms.actions]]\ntype = \"filter\"\ninclude_tables = [\"none\"]\n\n\
         [[pipeline.routes]]\ntable_pattern = \"public.audit_*\"",
    );
    let report = Files::new(&config).run(example);
    assert_eq!(report.outcome, Outcome::Pass, "{}", render(&report));
}
