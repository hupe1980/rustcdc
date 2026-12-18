use super::{DEADLINE, Report, report, source};
use crate::{
    config::{
        AppConfig,
        pipeline::{TransformActionConfig, TransformRuntimeMode, resolve_routes},
        schema::SinkConfig,
    },
    pipeline::transform::{PreflightProbes, RuleChain},
    sink::{KafkaSink, TopicWrite},
    topic::{QualifiedTable, TopicResolver},
};
use futures::{FutureExt, StreamExt, stream};
use std::{collections::HashSet, io::Write, sync::Arc};

// Probe expansion allocates several events per relation. Never check just a prefix.
#[cfg(any(feature = "postgres", feature = "sqlserver", feature = "mysql"))]
pub(super) const TABLE_LIMIT: usize = 4096;
const MAX_IN_FLIGHT: usize = 4;

#[derive(serde::Serialize)]
pub(super) struct Counts {
    expected: usize,
    missing: Option<usize>,
    write: &'static str,
    render_errors: usize,
}

impl Counts {
    pub(super) fn write(&self, out: &mut impl Write) -> std::io::Result<()> {
        let missing = self
            .missing
            .map_or_else(|| "unknown".into(), |n| n.to_string());
        writeln!(
            out,
            "  Topics  {} expected, {missing} missing, {} render errors, topic WRITE {}",
            self.expected, self.render_errors, self.write
        )
    }
}

fn targets(config: &AppConfig, tables: Vec<QualifiedTable>) -> Option<Vec<Vec<QualifiedTable>>> {
    let pipeline = &config.pipeline;
    // Outbox destinations and arbitrary modules depend on real payloads.
    if pipeline.transform_runtime.mode == TransformRuntimeMode::Wasm
        || pipeline
            .transforms
            .iter()
            .flat_map(|rule| &rule.actions)
            .any(|action| matches!(action, TransformActionConfig::Outbox { .. }))
    {
        return None;
    }
    if pipeline.transforms.is_empty() && pipeline.routes.is_empty() {
        return Some(vec![tables]);
    }
    let chain = RuleChain::compile(pipeline.transforms.clone()).ok()?;
    let (default, routes) = PreflightProbes::predict_rows(&tables, &chain)
        .ok()?
        .split(&pipeline.routes);
    Some(
        std::iter::once(default)
            .chain(routes)
            .map(|p| p.row_tables())
            .collect(),
    )
}

fn finding(status: &'static str, code: &'static str, action: &'static str) -> Report {
    report(
        "sink.topic",
        "destination administrator",
        "Kafka catalog visibility for configured literals or predicted row topics. Delivery and transaction permissions remain unverified.",
        status,
        code,
        action,
    )
}

async fn file_destination(path: &std::path::Path, deadline: tokio::time::Instant) -> Report {
    use rustcdc::sink::file_jsonl::{FileJsonlSink, JsonlPathStatus as PathStatus};
    let path = path.to_owned();
    let result = tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || FileJsonlSink::inspect_path(path)),
    )
    .await;
    let (status, code, action) = match result {
        Ok(Ok(Ok(PathStatus::Regular))) => (
            "pass",
            "file_jsonl_regular",
            "Check append access, rotation rights and free space separately.",
        ),
        Ok(Ok(Ok(PathStatus::Missing))) => (
            "pass",
            "file_jsonl_missing",
            "Startup creates missing directories and the file. Verify creation rights and free space.",
        ),
        Ok(Ok(Ok(PathStatus::Invalid))) => (
            "fail",
            "file_jsonl_invalid",
            "Specify a filename without a trailing directory separator.",
        ),
        Ok(Ok(Ok(PathStatus::ParentInvalid))) => (
            "fail",
            "file_jsonl_parent_invalid",
            "Use a directory for each parent component.",
        ),
        Ok(Ok(Ok(PathStatus::NotRegular))) => (
            "fail",
            "file_jsonl_not_regular",
            "Select a regular file. Directories, final symlinks and special files cannot receive JSONL.",
        ),
        _ => (
            "unknown",
            "file_jsonl_unknown",
            "Check filesystem availability and directory traversal permissions.",
        ),
    };
    report(
        "sink.file",
        "pipeline operator",
        "JSONL path structure only. Writes, rotation and durability are unverified.",
        status,
        code,
        action,
    )
}

async fn destination(
    sink: &SinkConfig,
    tables: Option<&[QualifiedTable]>,
    route: Option<usize>,
    deadline: tokio::time::Instant,
) -> Report {
    if route.is_some() && tables.is_some_and(|tables| tables.is_empty()) {
        return finding(
            "fail",
            "route_unmatched",
            "Check route order, table pattern and stream selection.",
        );
    }
    let SinkConfig::Kafka(kafka) = sink else {
        return finding(
            "unsupported",
            "sink_unsupported",
            "Use the destination setup guide for this sink.",
        );
    };
    let Ok(template) = kafka.topic_template() else {
        return finding(
            "fail",
            "kafka_template_invalid",
            "Correct the topic template.",
        );
    };
    let mut expected = HashSet::new();
    let mut render_errors = 0;
    if let Some(topic) = template.as_literal() {
        expected.insert(Arc::<str>::from(topic));
    } else {
        let Some(tables) = tables else {
            return selection_unknown();
        };
        if tables.is_empty() {
            return finding(
                "pass",
                "kafka_fallback_unused",
                "No row probes reached the default template.",
            );
        }
        let mut resolver = TopicResolver::new(template, kafka.topic_naming.clone());
        for table in tables {
            match resolver.resolve(table.schema.as_deref(), &table.table) {
                Ok(topic) => {
                    expected.insert(topic);
                }
                Err(_) => render_errors += 1,
            }
        }
    }
    let count = expected.len();
    let (missing, mut write) =
        tokio::time::timeout_at(deadline, KafkaSink::topic_evidence(kafka, &expected))
            .await
            .unwrap_or((None, TopicWrite::Unknown));
    if render_errors > 0 && write == TopicWrite::Allowed {
        write = TopicWrite::Unknown;
    }
    let mut row = if write == TopicWrite::Denied {
        finding(
            "fail",
            "kafka_write_denied",
            "Check topic WRITE grants for this destination. Review missing topics and render errors separately.",
        )
    } else if render_errors > 0 {
        finding(
            "fail",
            "kafka_topic_render_failed",
            "Check naming policy, length and collisions. Review missing topics separately.",
        )
    } else if missing.is_none() {
        finding(
            "unknown",
            "kafka_topic_unknown",
            "Check broker connectivity, security and Describe permissions.",
        )
    } else if missing != Some(0) {
        finding(
            "fail",
            "kafka_topic_not_visible",
            "Check topic names, Describe permissions and metadata propagation.",
        )
    } else if route.is_some() && tables.is_none() {
        selection_unknown()
    } else {
        finding(
            "pass",
            "kafka_topic_visible",
            if write == TopicWrite::Allowed {
                "Check transactional permissions and actual delivery separately."
            } else {
                "Verify topic WRITE permissions separately before capture."
            },
        )
    };
    row.topics = Some(Counts {
        expected: count,
        missing,
        write: write.label(),
        render_errors,
    });
    row
}

fn selection_unknown() -> Report {
    finding(
        "unknown",
        "kafka_selection_unknown",
        "Topic expansion requires a known source selection of up to 4096 tables. Verify other sources and dynamic transforms separately.",
    )
}

pub(super) async fn pipeline(config: &AppConfig) -> Vec<Report> {
    let routes = &config.pipeline.routes;
    let Ok(named) = resolve_routes(routes, &config.sinks) else {
        let (mut rows, _) = source(config, false).await;
        rows.push(finding(
            "fail",
            "route_invalid",
            "Check that each named sink is declared and referenced exactly once.",
        ));
        return rows;
    };
    let sinks = std::iter::once(&config.sink).chain(named);
    let collect = !routes.is_empty()
        || matches!(&config.sink, SinkConfig::Kafka(k) if k.topic_template().is_ok_and(|t| t.is_templated()));
    let deadline = tokio::time::Instant::now() + DEADLINE;
    let mut rows = Vec::new();
    // Literal defaults remain independently observable even if the source stalls.
    let destinations = {
        let selection = async {
            let (reports, tables) = source(config, collect).await;
            rows = reports;
            tables.and_then(|t| targets(config, t)).map(Arc::new)
        }
        .shared();
        let probes = stream::iter(sinks.enumerate())
            .map(|(index, sink)| {
                let selection = selection.clone();
                async move {
                    let route = index.checked_sub(1);
                    if let SinkConfig::FileJsonl(file) = sink {
                        let mut row = file_destination(&file.path, deadline).await;
                        row.route_index = route;
                        return row;
                    }
                    let independent = route.is_none()
                        && matches!(sink, SinkConfig::Kafka(k) if k.topic_template().is_ok_and(|t| !t.is_templated()));
                    let selected = if independent { None } else { selection.await };
                    let tables = selected.as_ref().map(|v| v[index].as_slice());
                    let mut row = destination(sink, tables, route, deadline).await;
                    row.route_index = route;
                    row
                }
            })
            .buffered(MAX_IN_FLIGHT)
            .collect::<Vec<_>>();
        tokio::join!(selection.clone(), probes)
    };
    let (selected, reports) = destinations;
    for row in reports {
        if row.scope == "sink.file"
            && let Some(route) = row.route_index
        {
            let evidence = selected
                .as_ref()
                .map(|tables| !tables[route + 1].is_empty());
            let (status, code, action) = match evidence {
                Some(true) => (
                    "pass",
                    "route_matched",
                    "Verify payload-dependent routing separately.",
                ),
                Some(false) => (
                    "fail",
                    "route_unmatched",
                    "Check route order, table pattern and stream selection.",
                ),
                None => (
                    "unknown",
                    "route_selection_unknown",
                    "Check source selection and dynamic transforms.",
                ),
            };
            let mut coverage = report(
                "sink.route",
                "pipeline operator",
                "Predicted rows reach this route.",
                status,
                code,
                action,
            );
            coverage.route_index = Some(route);
            rows.push(coverage);
        }
        rows.push(row);
    }
    rows
}
