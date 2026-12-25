//! `rustcdc test`: run example events through the configured transforms and routes, and
//! compare what each destination would receive.
//!
//! Nothing is opened, resolved or written: the rules and routes are the ones `run` compiles,
//! and the destinations are names. Encoding and delivery are not covered.

use std::path::Path;

use rustcdc::core::{BeforeImage, Event, Operation, SourceMetadata};
use rustcdc::pipeline::TableRouter;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::cli::TestArgs;
use crate::config::offline::{self, OfflineConfig};
use crate::config::pipeline::{TransformRuntimeMode, resolve_routes};
use crate::config::sink::SinkConfig;
use crate::error::{AppError, ConfigError};
use crate::pipeline::transform::RuleChain;

/// Limits of one run, checked before any event is processed.
const MAX_FILE_BYTES: u64 = 1 << 20;
const MAX_TESTS: usize = 1_000;
const MAX_DELIVERIES: usize = 10_000;

/// Why a run did not pass. The exit code and the JSON `outcome` are the interface; the text is
/// for people.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Pass,
    /// An event arrived somewhere else, or as something else, than expected.
    Mismatch,
    /// The configuration or the test file cannot be used.
    Invalid,
    /// The configuration needs something an offline run cannot provide.
    Unsupported,
}

impl Outcome {
    fn exit_code(self) -> i32 {
        match self {
            Self::Pass => 0,
            Self::Mismatch => 1,
            Self::Invalid => 2,
            Self::Unsupported => 3,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TestFile {
    tests: Vec<TestCase>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TestCase {
    name: String,
    event: TestEvent,
    /// What arrives, in the order the destinations are configured.
    #[serde(default)]
    expect: Vec<Expected>,
    /// Nothing arrives anywhere. Written out, so that a forgotten `expect` is no pass.
    #[serde(default)]
    dropped: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TestEvent {
    /// `schema.table`, or `table`.
    table: String,
    op: String,
    #[serde(default)]
    primary_key: Vec<String>,
    before: Option<Map<String, Value>>,
    /// The key columns alone, as a source sends them without a full before-image.
    before_key: Option<Map<String, Value>>,
    after: Option<Map<String, Value>>,
    /// Columns of `after` the source did not send.
    #[serde(default)]
    unavailable: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    /// The destination by its configuration path: `sink`, `sinks.archive`, `sink.sinks[1]`.
    sink: String,
    table: Option<String>,
    op: Option<String>,
    primary_key: Option<Vec<String>>,
    /// Columns with their values. Columns not named here are not checked, unless `exact`.
    #[serde(default)]
    after: Map<String, Value>,
    #[serde(default)]
    before: Map<String, Value>,
    /// `after` names every column that may arrive, `masked`, `null` and `present` included.
    #[serde(default)]
    exact: bool,
    /// Columns that arrive, whatever their value.
    #[serde(default)]
    present: Vec<String>,
    /// Columns that arrive in neither image.
    #[serde(default)]
    absent: Vec<String>,
    /// Columns whose value in `event` appears in neither image, under any name.
    #[serde(default)]
    masked: Vec<String>,
    /// Columns that arrive as an explicit null.
    #[serde(default)]
    null: Vec<String>,
    /// Columns that arrive marked as not sent by the source.
    #[serde(default)]
    unavailable: Vec<String>,
}

#[derive(Debug, Serialize)]
struct Report {
    outcome: Outcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    tests: Vec<TestReport>,
}

#[derive(Debug, Serialize)]
struct TestReport {
    /// Position in the file, from 1.
    ordinal: usize,
    name: String,
    outcome: Outcome,
    /// The rules whose `when` matched, by destination: `pipeline` for `[[pipeline.transforms]]`.
    rules: Vec<AppliedRule>,
    problems: Vec<Problem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct AppliedRule {
    chain: String,
    rule: String,
}

/// One difference. Names columns and destinations, never a value.
#[derive(Debug, Serialize)]
struct Problem {
    /// The destination it concerns, or `pipeline`.
    at: String,
    message: String,
}

fn problem(at: &str, message: impl Into<String>) -> Problem {
    Problem {
        at: at.to_string(),
        message: message.into(),
    }
}

struct Fault {
    outcome: Outcome,
    message: String,
}

fn invalid(message: impl Into<String>) -> Fault {
    Fault {
        outcome: Outcome::Invalid,
        message: message.into(),
    }
}

fn unsupported(message: impl Into<String>) -> Fault {
    Fault {
        outcome: Outcome::Unsupported,
        message: message.into(),
    }
}

impl Report {
    fn failed(fault: Fault) -> Self {
        Self {
            outcome: fault.outcome,
            error: Some(fault.message),
            tests: Vec::new(),
        }
    }
}

/// Runs the tests and returns the process's exit code.
pub fn execute(args: &TestArgs, config_path: Option<&Path>) -> Result<i32, AppError> {
    let report = match config_path {
        Some(config_path) => run(config_path, &args.tests),
        None => Report::failed(invalid(ConfigError::NoConfigFile.to_string())),
    };
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report)
                .map_err(|e| AppError::Other(format!("cannot render the report: {e}")))?
        );
    } else {
        print!("{}", render(&report));
    }
    Ok(report.outcome.exit_code())
}

fn run(config_path: &Path, tests_path: &Path) -> Report {
    let loaded = offline::load(config_path)
        .map_err(|error| invalid(error.to_string()))
        .and_then(|config| Ok((Plan::compile(&config)?, read_tests(tests_path)?)))
        .and_then(|(plan, tests)| {
            if tests.len() * plan.destinations() > MAX_DELIVERIES {
                return Err(invalid(format!(
                    "{} tests over {} destinations exceed {MAX_DELIVERIES} deliveries; split the \
                     test file",
                    tests.len(),
                    plan.destinations()
                )));
            }
            Ok((plan, tests))
        });
    let (plan, tests) = match loaded {
        Ok(loaded) => loaded,
        Err(fault) => {
            return Report::failed(fault);
        }
    };
    let tests: Vec<TestReport> = tests
        .into_iter()
        .enumerate()
        .map(|(index, test)| plan.check(index + 1, test))
        .collect();
    Report {
        outcome: tests
            .iter()
            .map(|test| test.outcome)
            .max()
            .unwrap_or(Outcome::Invalid),
        error: None,
        tests,
    }
}

fn read_tests(path: &Path) -> Result<Vec<TestCase>, Fault> {
    let shown = path.display();
    let size = std::fs::metadata(path)
        .map_err(|error| invalid(format!("cannot read {shown}: {error}")))?
        .len();
    if size > MAX_FILE_BYTES {
        return Err(invalid(format!(
            "{shown} has {size} bytes; the limit is {MAX_FILE_BYTES}"
        )));
    }
    let text = std::fs::read_to_string(path)
        .map_err(|error| invalid(format!("cannot read {shown}: {error}")))?;
    // Parse errors name a place, not the text there: a test file may hold real rows.
    let file: TestFile = if path
        .extension()
        .is_some_and(|extension| extension == "json")
    {
        serde_json::from_str(&text).map_err(|error| {
            invalid(format!(
                "{shown} is not a test file (line {}, column {})",
                error.line(),
                error.column()
            ))
        })?
    } else {
        toml::from_str(&text).map_err(|error| {
            let line = error
                .span()
                .map_or(1, |span| 1 + text[..span.start].matches('\n').count());
            invalid(format!("{shown} is not a test file (line {line})"))
        })?
    };
    if file.tests.is_empty() || file.tests.len() > MAX_TESTS {
        return Err(invalid(format!(
            "{shown} holds {} tests; between 1 and {MAX_TESTS} are expected",
            file.tests.len()
        )));
    }
    Ok(file.tests)
}

/// Where a routed event goes: one destination, or the children of a fan-out.
struct Target {
    destinations: Vec<Destination>,
}

struct Destination {
    path: String,
    chain: RuleChain,
}

/// The configured rules and routes with every destination replaced by its name.
struct Plan {
    rules: RuleChain,
    router: TableRouter<Target>,
}

struct Delivered {
    sink: String,
    event: Event,
}

impl Plan {
    fn compile(config: &OfflineConfig) -> Result<Self, Fault> {
        if config.pipeline.transform_runtime.mode == TransformRuntimeMode::Wasm {
            return Err(unsupported(
                "pipeline.transform_runtime.mode = \"wasm\": an offline test runs no module",
            ));
        }
        let rules = compile(&config.pipeline.transforms)?;
        let named = resolve_routes(&config.pipeline.routes, &config.sinks)
            .map_err(|error| invalid(error.to_string()))?;
        let mut router = TableRouter::builder("test").default(target("sink", &config.sink)?);
        for (route, sink) in config.pipeline.routes.iter().zip(named) {
            router = router.route(
                route.table_pattern.clone(),
                target(&format!("sinks.{}", route.sink), sink)?,
            );
        }
        let router = router.build().map_err(|error| invalid(error.to_string()))?;
        Ok(Self { rules, router })
    }

    fn destinations(&self) -> usize {
        self.router
            .routes()
            .iter()
            .map(|route| route.sink.destinations.len())
            .chain(
                self.router
                    .default_sink()
                    .map(|sink| sink.destinations.len()),
            )
            .max()
            .unwrap_or(1)
    }

    /// The path an event takes in `run`: the pipeline's rules, the first matching route, then
    /// every child's rules before anything counts as delivered.
    fn deliver(
        &self,
        event: Event,
        rules: &mut Vec<AppliedRule>,
    ) -> Result<Vec<Delivered>, Problem> {
        let mut apply = |at: &str, chain: &RuleChain, event: Event| {
            chain
                .apply_observed(event, |rule| {
                    rules.push(AppliedRule {
                        chain: at.to_string(),
                        rule: rule.to_string(),
                    });
                })
                .map_err(|error| problem(at, failed_rule(&error)))
        };
        let Some(event) = apply("pipeline", &self.rules, event)? else {
            return Ok(Vec::new());
        };
        let Some(target) = self.router.route_for(&event) else {
            return Ok(Vec::new());
        };
        let mut delivered = Vec::new();
        for destination in &target.destinations {
            if let Some(event) = apply(&destination.path, &destination.chain, event.clone())? {
                delivered.push(Delivered {
                    sink: destination.path.clone(),
                    event,
                });
            }
        }
        Ok(delivered)
    }

    fn check(&self, ordinal: usize, test: TestCase) -> TestReport {
        let mut rules = Vec::new();
        let (outcome, problems) = match test.event.build(&test) {
            Err(message) => (Outcome::Invalid, vec![problem("test", message)]),
            Ok(event) => {
                let problems = match self.deliver(event, &mut rules) {
                    Ok(delivered) => compare(&test, &delivered),
                    Err(problem) => vec![problem],
                };
                let outcome = if problems.is_empty() {
                    Outcome::Pass
                } else {
                    Outcome::Mismatch
                };
                (outcome, problems)
            }
        };
        TestReport {
            ordinal,
            name: test.name,
            outcome,
            rules,
            problems,
        }
    }
}

fn compile(rules: &[crate::config::pipeline::TransformRuleConfig]) -> Result<RuleChain, Fault> {
    for rule in rules {
        rule.validate().map_err(invalid)?;
    }
    RuleChain::compile(rules.to_vec()).map_err(|error| invalid(error.report().to_string()))
}

fn target(path: &str, sink: &SinkConfig) -> Result<Target, Fault> {
    let destinations = match sink {
        SinkConfig::Fan(fan) => fan
            .sinks
            .iter()
            .enumerate()
            .map(|(index, child)| {
                Ok(Destination {
                    path: format!("{path}.sinks[{index}]"),
                    chain: compile(&child.transforms)?,
                })
            })
            .collect::<Result<_, Fault>>()?,
        _ => vec![Destination {
            path: path.to_string(),
            chain: compile(&[])?,
        }],
    };
    Ok(Target { destinations })
}

/// The outermost context names the rule. What is beneath it may quote the row.
fn failed_rule(error: &rustcdc::Error) -> String {
    match error {
        rustcdc::Error::Context { context, .. } => format!("{context} failed on this event"),
        _ => "the rules leave an event that is not valid".to_string(),
    }
}

impl TestEvent {
    fn build(&self, test: &TestCase) -> Result<Event, String> {
        match (test.dropped, test.expect.is_empty()) {
            (true, false) => return Err("`dropped = true` and `expect` exclude each other".into()),
            (false, true) => {
                return Err("nothing is expected: add `expect`, or `dropped = true`".into());
            }
            _ => {}
        }
        let op: Operation = self
            .op
            .parse()
            .map_err(|_| "event.op is no operation".to_string())?;
        let (schema, table) = match self.table.split_once('.') {
            Some((schema, table)) => (Some(schema), table),
            None => (None, self.table.as_str()),
        };
        let before = match (&self.before, &self.before_key) {
            (Some(_), Some(_)) => {
                return Err("event.before and event.before_key exclude each other".into());
            }
            (Some(row), None) => BeforeImage::full(Value::Object(row.clone())),
            (None, Some(key)) => BeforeImage::KeyOnly {
                key: Value::Object(key.clone()),
            },
            (None, None) => BeforeImage::Unavailable,
        };
        let mut event = Event::builder(table, op)
            .source(SourceMetadata::new("test", "0", 1))
            .ts(1)
            .build();
        event.schema = schema.map(str::to_string);
        event.before = before;
        event.after = self.after.clone().map(Value::Object);
        event.unavailable_columns.clone_from(&self.unavailable);
        event.primary_key = (!self.primary_key.is_empty()).then(|| self.primary_key.clone());
        event
            .validate()
            .map_err(|error| format!("event is not one a source sends: {error}"))?;
        for expected in &test.expect {
            for column in &expected.masked {
                if self.values_of(column).next().is_none() {
                    return Err(format!(
                        "masked column '{column}' has no value in event, so nothing would be checked"
                    ));
                }
            }
        }
        Ok(event)
    }

    fn values_of<'a>(&'a self, column: &'a str) -> impl Iterator<Item = &'a Value> {
        [&self.before, &self.before_key, &self.after]
            .into_iter()
            .flatten()
            .filter_map(move |row| row.get(column))
            .filter(|value| !value.is_null())
    }
}

fn compare(test: &TestCase, delivered: &[Delivered]) -> Vec<Problem> {
    let mut problems = Vec::new();
    let arrived: Vec<&str> = delivered.iter().map(|d| d.sink.as_str()).collect();
    let expected: Vec<&str> = test.expect.iter().map(|e| e.sink.as_str()).collect();
    if arrived != expected {
        let list = |sinks: &[&str]| match sinks {
            [] => "nowhere".to_string(),
            sinks => sinks.join(", "),
        };
        problems.push(problem(
            "pipeline",
            format!(
                "expected at {}, arrives at {}",
                list(&expected),
                list(&arrived)
            ),
        ));
    }
    for expected in &test.expect {
        if let Some(delivered) = delivered.iter().find(|d| d.sink == expected.sink) {
            compare_event(test, expected, &delivered.event, &mut problems);
        }
    }
    problems
}

fn compare_event(test: &TestCase, expected: &Expected, event: &Event, problems: &mut Vec<Problem>) {
    let at = expected.sink.as_str();
    let mut report = |message: String| problems.push(problem(at, message));

    let table = event.qualified_table_name();
    if let Some(expected) = &expected.table
        && *expected != table
    {
        report(format!("expected table '{expected}', arrives as '{table}'"));
    }
    if let Some(expected) = &expected.op
        && expected != event.op.to_str()
    {
        report(format!(
            "expected operation '{expected}', arrives as '{}'",
            event.op.to_str()
        ));
    }
    if let Some(expected) = &expected.primary_key
        && event.primary_key.as_ref() != Some(expected)
    {
        report(format!(
            "expected primary key {expected:?}, arrives with {:?}",
            event.primary_key.as_deref().unwrap_or(&[])
        ));
    }

    let empty = Map::new();
    let after = event
        .after
        .as_ref()
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let before = event
        .before
        .row()
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    for (image, expected, row) in [
        ("after", &expected.after, after),
        ("before", &expected.before, before),
    ] {
        for (column, value) in expected {
            match row.get(column) {
                None => report(format!("{image}.{column} does not arrive")),
                Some(arrived) if arrived != value => {
                    report(format!("{image}.{column} arrives with another value"));
                }
                Some(_) => {}
            }
        }
    }
    for column in &expected.present {
        if !after.contains_key(column) && !before.contains_key(column) {
            report(format!("column '{column}' does not arrive"));
        }
    }
    for column in &expected.absent {
        if after.contains_key(column) || before.contains_key(column) {
            report(format!("column '{column}' arrives"));
        }
    }
    for column in &expected.null {
        if after.get(column) != Some(&Value::Null) {
            report(format!("after.{column} does not arrive as null"));
        }
    }
    for column in &expected.unavailable {
        if !event.unavailable_columns.contains(column) {
            report(format!("after.{column} is not marked unavailable"));
        }
    }
    for column in &expected.masked {
        for value in test.event.values_of(column) {
            for (image, row) in [("before", before), ("after", after)] {
                for (name, _) in row.iter().filter(|(_, arrived)| holds(arrived, value)) {
                    report(format!(
                        "{image}.{name} carries the raw value of '{column}'"
                    ));
                }
            }
        }
    }
    if expected.exact {
        let named = |column: &String| {
            expected.after.contains_key(column)
                || [&expected.present, &expected.masked, &expected.null]
                    .iter()
                    .any(|list| list.contains(column))
        };
        for column in after.keys().filter(|column| !named(column)) {
            report(format!("column '{column}' arrives and is not expected"));
        }
    }
}

/// Whether `arrived` is `raw`, holds it, or holds its text.
fn holds(arrived: &Value, raw: &Value) -> bool {
    if arrived == raw {
        return true;
    }
    match arrived {
        Value::Object(map) => map.values().any(|value| holds(value, raw)),
        Value::Array(items) => items.iter().any(|value| holds(value, raw)),
        Value::String(text) => {
            let raw = match raw {
                Value::String(raw) => raw.clone(),
                other => other.to_string(),
            };
            // A short value is contained in unrelated text by chance.
            *text == raw || (raw.len() >= 4 && text.contains(&raw))
        }
        _ => false,
    }
}

fn render(report: &Report) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    if let Some(error) = &report.error {
        let kind = match report.outcome {
            Outcome::Unsupported => "unsupported",
            _ => "invalid",
        };
        let _ = writeln!(out, "{kind}: {error}");
        return out;
    }
    for test in &report.tests {
        let verdict = match test.outcome {
            Outcome::Pass => "ok",
            Outcome::Mismatch => "FAILED",
            Outcome::Invalid => "INVALID",
            Outcome::Unsupported => "UNSUPPORTED",
        };
        let _ = writeln!(out, "{verdict:<7} {}. {}", test.ordinal, test.name);
        for problem in &test.problems {
            let _ = writeln!(out, "        {}: {}", problem.at, problem.message);
        }
        if test.outcome == Outcome::Mismatch {
            let rules: Vec<String> = test
                .rules
                .iter()
                .map(|applied| format!("{} ({})", applied.rule, applied.chain))
                .collect();
            let _ = writeln!(
                out,
                "        rules that applied: {}",
                if rules.is_empty() {
                    "none".to_string()
                } else {
                    rules.join(", ")
                }
            );
        }
    }
    let passed = report
        .tests
        .iter()
        .filter(|test| test.outcome == Outcome::Pass)
        .count();
    let _ = writeln!(
        out,
        "{passed} of {} passed. Transforms and routes were checked, encoding and delivery were not.",
        report.tests.len()
    );
    out
}

#[cfg(test)]
#[path = "test_tests.rs"]
mod tests;
