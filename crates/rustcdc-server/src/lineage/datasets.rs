//! What the rest of a lineage graph calls the captured tables and the places rows go.
//!
//! Names follow the OpenLineage naming conventions, so a table rustcdc reads is the same
//! node a Spark or dbt job that reads it reports, and a topic it writes is the node a
//! consumer of that topic reports.

use rustcdc::RouteTarget;
use rustlineage::Dataset;
use rustlineage::facets::Catalog;
use serde::Serialize;

use std::sync::Arc;

use crate::config::schema::{AppConfig, IcebergCatalogConfig, SinkConfig};
use crate::config::sink::IcebergLayout;
use crate::pipeline::transform::RuleChain;
use crate::topic::{TopicResolver, TopicTemplate};

/// A dataset's identity in the lineage graph.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct DatasetId {
    pub namespace: String,
    pub name: String,
}

impl DatasetId {
    fn of(dataset: Dataset) -> Self {
        Self {
            namespace: dataset.namespace,
            name: dataset.name,
        }
    }
}

/// One place a delivered row lands.
#[derive(Debug, Clone)]
pub(crate) struct Output {
    pub id: DatasetId,
    /// The destination's records carry the row's columns under their own names, so a
    /// column that arrived untouched is the same column there.
    pub carries_columns: bool,
    pub catalog: Option<Catalog>,
}

/// Names inputs from the source configuration and outputs from the sink configurations,
/// indexed the way the router indexes its targets.
#[derive(Debug)]
pub(crate) struct Naming {
    source: SourceNaming,
    default: Vec<Destination>,
    routes: Vec<Vec<Destination>>,
    chains: Arc<ChildChains>,
}

/// Where a fan-out child's own transforms put a row: `None` when they dropped it, else
/// the routed `(schema, table)`. One per chained child of the row's target, in order.
pub(crate) type ChildOutcomes = Vec<Option<(Option<String>, String)>>;

/// The fan-out child chains behind each router target, in the order of their
/// `Destination::Chained` slots. Read on the delivery path, without the tracker's lock.
#[derive(Debug, Default)]
pub(crate) struct ChildChains {
    default: Vec<RuleChain>,
    routes: Vec<Vec<RuleChain>>,
}

impl ChildChains {
    /// Run `event` through each chained child of `target`.
    ///
    /// A failing chain counts as dropping the row: the fan-out delivers such an event to
    /// no child, so nothing reaches any output.
    pub fn outcomes(&self, target: RouteTarget, event: &rustcdc::Event) -> ChildOutcomes {
        let chains = match target {
            RouteTarget::Route(index) => match self.routes.get(index) {
                Some(chains) => chains,
                None => return Vec::new(),
            },
            RouteTarget::Default => &self.default,
        };
        chains
            .iter()
            .map(|chain| {
                chain
                    .apply(event.clone())
                    .ok()
                    .flatten()
                    .map(|shaped| (shaped.schema, shaped.table))
            })
            .collect()
    }

    pub fn is_empty(&self) -> bool {
        self.default.is_empty() && self.routes.iter().all(Vec::is_empty)
    }
}

impl Naming {
    pub fn new(config: &AppConfig) -> Result<Self, String> {
        let source_namespace = config
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.source_namespace.clone());
        let mut chains = ChildChains::default();
        let mut routes = Vec::with_capacity(config.pipeline.routes.len());
        for route in &config.pipeline.routes {
            let sink = config
                .sinks
                .iter()
                .find(|named| named.name == route.sink)
                .ok_or_else(|| format!("route sink '{}' is not configured", route.sink))?;
            let mut route_chains = Vec::new();
            routes.push(destinations(&sink.sink, &mut route_chains)?);
            chains.routes.push(route_chains);
        }
        let default = destinations(&config.sink, &mut chains.default)?;
        Ok(Self {
            source: SourceNaming::new(config, source_namespace),
            default,
            routes,
            chains: Arc::new(chains),
        })
    }

    pub fn child_chains(&self) -> Arc<ChildChains> {
        Arc::clone(&self.chains)
    }

    pub fn input(&self, schema: Option<&str>, table: &str) -> DatasetId {
        self.source.input(schema, table)
    }

    /// The outputs of a row the router sent to `target`, under the routed `schema.table`.
    /// `children` is what each chained fan-out child's transforms made of it.
    pub fn outputs(
        &mut self,
        target: RouteTarget,
        schema: Option<&str>,
        table: &str,
        children: &[Option<(Option<String>, String)>],
        out: &mut Vec<Output>,
    ) {
        let destinations = match target {
            RouteTarget::Route(index) => match self.routes.get_mut(index) {
                Some(destinations) => destinations,
                None => return,
            },
            RouteTarget::Default => &mut self.default,
        };
        resolve(destinations, schema, table, children, true, out);
    }
}

fn resolve(
    destinations: &mut [Destination],
    schema: Option<&str>,
    table: &str,
    children: &[Option<(Option<String>, String)>],
    carries_columns: bool,
    out: &mut Vec<Output>,
) {
    for destination in destinations {
        match destination {
            Destination::Fixed(output) => out.push(Output {
                carries_columns: output.carries_columns && carries_columns,
                ..output.clone()
            }),
            Destination::Kafka { namespace, topics } => {
                // The sink refuses an event whose topic does not resolve, so no row
                // reached a topic this cannot name.
                if let Ok(topic) = topics.resolve(schema, table) {
                    out.push(Output {
                        id: DatasetId {
                            namespace: namespace.clone(),
                            name: topic.to_string(),
                        },
                        carries_columns,
                        catalog: None,
                    });
                }
            }
            Destination::Iceberg {
                catalog,
                namespace,
                template,
            } => {
                if let Ok((name, _)) = crate::sink::iceberg_table_name(template, schema, table) {
                    out.push(Output {
                        id: DatasetId::of(Dataset::iceberg(
                            catalog.clone(),
                            format!("{namespace}.{name}"),
                        )),
                        carries_columns,
                        catalog: Some(catalog.clone()),
                    });
                }
            }
            // Column lineage is not claimed through a child's chain: its rules can rename,
            // mask or replace columns, and the shape the row was delivered with describes
            // the pipeline's event, not this child's copy.
            Destination::Chained { slot, inner } => {
                if let Some(Some((schema, table))) = children.get(*slot) {
                    resolve(inner, schema.as_deref(), table, &[], false, out);
                }
            }
        }
    }
}

#[derive(Debug)]
struct SourceNaming {
    namespace: String,
    /// Prefixed to `schema.table` where the convention names the database too.
    database: Option<String>,
}

impl SourceNaming {
    fn new(config: &AppConfig, namespace_override: Option<String>) -> Self {
        let (namespace, database) = source_namespace(config);
        Self {
            namespace: namespace_override.unwrap_or(namespace),
            database,
        }
    }

    fn input(&self, schema: Option<&str>, table: &str) -> DatasetId {
        let mut name = String::new();
        for part in [self.database.as_deref(), schema.filter(|s| !s.is_empty())]
            .into_iter()
            .flatten()
        {
            name.push_str(part);
            name.push('.');
        }
        name.push_str(table);
        DatasetId {
            namespace: self.namespace.clone(),
            name,
        }
    }
}

fn source_namespace(config: &AppConfig) -> (String, Option<String>) {
    #[allow(unused_imports)]
    use crate::config::schema::SourceDriver;
    match &config.source.driver {
        #[cfg(feature = "postgres")]
        SourceDriver::Postgres(pg) => (
            format!("postgres://{}", host_port(&pg.host, pg.port)),
            Some(pg.database.clone()),
        ),
        // MySQL's schema is its database: `{database}.{table}` is `{schema}.{table}`.
        #[cfg(feature = "mysql")]
        SourceDriver::Mysql(my) => (format!("mysql://{}", host_port(&my.host, my.port)), None),
        #[cfg(feature = "mysql")]
        SourceDriver::Mariadb(maria) => (
            format!("mysql://{}", host_port(&maria.host, maria.port)),
            None,
        ),
        #[cfg(feature = "sqlserver")]
        SourceDriver::Sqlserver(ms) => (
            format!("mssql://{}", host_port(&ms.host, ms.port)),
            Some(ms.database.clone()),
        ),
        #[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlserver")))]
        _ => (String::from("unknown://"), None),
    }
}

/// What only this pipeline reads from its source: the server, plus the resource the source
/// lets one reader hold — a PostgreSQL slot, a MySQL or MariaDB `server_id`. Two pipelines
/// cannot share either, so two pipelines never share an identity. SQL Server has no such
/// resource, so its identity is the database.
pub(crate) fn source_identity(config: &AppConfig) -> String {
    #[allow(unused_imports)]
    use crate::config::schema::SourceDriver;
    let (namespace, database) = source_namespace(config);
    match &config.source.driver {
        #[cfg(feature = "postgres")]
        SourceDriver::Postgres(pg) => {
            format!("{namespace}/{}/{}", pg.database, pg.replication_slot_name)
        }
        #[cfg(feature = "mysql")]
        SourceDriver::Mysql(my) => format!("{namespace}/server_id={}", my.server_id),
        #[cfg(feature = "mysql")]
        SourceDriver::Mariadb(maria) => format!("{namespace}/server_id={}", maria.server_id),
        #[allow(unreachable_patterns)]
        _ => match database {
            Some(database) => format!("{namespace}/{database}"),
            None => namespace,
        },
    }
}

fn host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

#[derive(Debug)]
enum Destination {
    Fixed(Output),
    /// A fan-out child with its own transforms: its outputs are named from what they make
    /// of the row, `slot` indexing the target's `ChildChains`.
    Chained {
        slot: usize,
        inner: Vec<Destination>,
    },
    /// One typed table per row's table, named exactly as the sink names it. A row the sink
    /// dead-letters is counted here too: lineage follows configuration, not each row's fate.
    Iceberg {
        catalog: Catalog,
        namespace: String,
        template: TopicTemplate,
    },
    /// The topic depends on the row's table, resolved exactly as the sink resolves it.
    Kafka {
        namespace: String,
        topics: TopicResolver,
    },
}

fn destinations(
    sink: &SinkConfig,
    chains: &mut Vec<RuleChain>,
) -> Result<Vec<Destination>, String> {
    let fixed = |id: DatasetId, carries_columns: bool| {
        Destination::Fixed(Output {
            id,
            carries_columns,
            catalog: None,
        })
    };
    Ok(match sink {
        SinkConfig::Stdout(_) => Vec::new(),
        SinkConfig::Fan(fan) => {
            let mut all = Vec::new();
            for (i, child) in fan.sinks.iter().enumerate() {
                let inner = destinations(&child.sink, chains)?;
                if child.transforms.is_empty() {
                    all.extend(inner);
                } else {
                    let chain = RuleChain::compile(child.transforms.clone())
                        .map_err(|e| format!("sink.sinks[{i}].transforms: {e}"))?;
                    chains.push(chain);
                    all.push(Destination::Chained {
                        slot: chains.len() - 1,
                        inner,
                    });
                }
            }
            all
        }
        SinkConfig::FileJsonl(file) => vec![fixed(
            DatasetId::of(Dataset::file(file.path.display().to_string())),
            true,
        )],
        SinkConfig::Http(http) => {
            let url = url::Url::parse(&http.url).map_err(|e| format!("sink.url: {e}"))?;
            let host = url.host_str().unwrap_or_default();
            let namespace = match url.port_or_known_default() {
                Some(port) => format!("{}://{}:{port}", url.scheme(), host),
                None => format!("{}://{}", url.scheme(), host),
            };
            // The path names the endpoint; the query is request detail and may carry a key.
            vec![fixed(
                DatasetId {
                    namespace,
                    name: url.path().to_string(),
                },
                true,
            )]
        }
        SinkConfig::Kafka(kafka) => {
            let template = TopicTemplate::parse(&kafka.topic)?;
            vec![Destination::Kafka {
                namespace: Dataset::kafka(&kafka.brokers, "").namespace,
                topics: TopicResolver::new(template, kafka.topic_naming.clone()),
            }]
        }
        SinkConfig::Iceberg(iceberg) => {
            let catalog = match &iceberg.catalog {
                IcebergCatalogConfig::Rest(rest) => Catalog::iceberg_rest(
                    rest.uri.trim(),
                    rest.warehouse
                        .as_deref()
                        .unwrap_or(rest.uri.as_str())
                        .trim(),
                ),
                IcebergCatalogConfig::S3Tables(s3) => Catalog {
                    framework: "iceberg".into(),
                    kind: "s3tables".into(),
                    name: s3.table_bucket_arn.trim().into(),
                    metadata_uri: Some(s3.table_bucket_arn.trim().into()),
                    ..Catalog::default()
                },
            };
            match iceberg.layout {
                // The log's columns are the change envelope's, not the row's.
                IcebergLayout::EventLog => {
                    let table = format!("{}.{}", iceberg.namespace, iceberg.table_template());
                    vec![Destination::Fixed(Output {
                        id: DatasetId::of(Dataset::iceberg(catalog.clone(), table)),
                        carries_columns: false,
                        catalog: Some(catalog),
                    })]
                }
                IcebergLayout::TablePerSource => vec![Destination::Iceberg {
                    catalog,
                    namespace: iceberg.namespace.clone(),
                    template: TopicTemplate::parse(iceberg.table_template())?,
                }],
            }
        }
        // The pipe maps the record onto its table; rustcdc is configured with the pipe.
        SinkConfig::Snowflake(snowflake) => vec![fixed(
            DatasetId::of(Dataset::snowflake(
                snowflake.account.trim().to_ascii_lowercase(),
                format!(
                    "{}.{}.{}",
                    snowflake.database, snowflake.schema, snowflake.pipe
                ),
            )),
            false,
        )],
        SinkConfig::Zerobus(zerobus) => {
            let host = url::Url::parse(&zerobus.unity_catalog_url)
                .ok()
                .and_then(|url| url.host_str().map(str::to_string))
                .unwrap_or_else(|| zerobus.unity_catalog_url.clone());
            vec![fixed(
                DatasetId {
                    namespace: format!("unitycatalog://{host}"),
                    name: zerobus.table.clone(),
                },
                false,
            )]
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn naming(sink: &str, extra: &str) -> Naming {
        let config = crate::lineage::test_config(&format!(
            "{sink}\n\n[lineage]\njob = \"orders-cdc\"\nurl = \"https://lineage.example.com\"\n{extra}\n"
        ));
        Naming::new(&config).expect("naming builds")
    }

    fn outputs(naming: &mut Naming, target: RouteTarget, table: &str) -> Vec<(String, bool)> {
        let mut out = Vec::new();
        naming.outputs(target, Some("public"), table, &[], &mut out);
        out.into_iter()
            .map(|o| {
                (
                    format!("{}/{}", o.id.namespace, o.id.name),
                    o.carries_columns,
                )
            })
            .collect()
    }

    #[test]
    fn dataset_naming_postgres_input_names_database_schema_and_table() {
        let naming = naming("[sink]\ntype = \"stdout\"", "");
        let id = naming.input(Some("public"), "orders");
        assert_eq!(id.namespace, "postgres://localhost:5432");
        assert_eq!(id.name, "app.public.orders");
    }

    /// The slot is what only one pipeline can hold, so it is in the identity; the sink path
    /// tells two sinks of one pipeline apart.
    #[test]
    fn the_writer_id_names_the_slot_and_the_path() {
        let config = crate::lineage::test_config("[sink]\ntype = \"stdout\"\n");
        let identity = source_identity(&config);
        assert_eq!(identity, "postgres://localhost:5432/app/cdc_slot");
        let ctx = crate::sink::SinkBuildContext::new(1)
            .with_source_identity(identity)
            .with_path("sinks.lake");
        assert_eq!(
            ctx.default_writer_id(),
            "postgres://localhost:5432/app/cdc_slot#sinks.lake"
        );
    }

    #[test]
    fn dataset_naming_source_namespace_overrides_the_configured_host() {
        let naming = naming(
            "[sink]\ntype = \"stdout\"",
            "source_namespace = \"postgres://db.prod:5432\"",
        );
        assert_eq!(
            naming.input(Some("public"), "orders").namespace,
            "postgres://db.prod:5432"
        );
    }

    #[test]
    fn dataset_naming_ipv6_hosts_are_bracketed() {
        assert_eq!(host_port("::1", 5432), "[::1]:5432");
        assert_eq!(host_port("[::1]", 5432), "[::1]:5432");
        assert_eq!(host_port("db", 3306), "db:3306");
    }

    #[test]
    fn dataset_naming_mysql_and_sqlserver_follow_their_conventions() {
        let mysql = SourceNaming {
            namespace: format!("mysql://{}", host_port("db", 3306)),
            database: None,
        };
        let id = mysql.input(Some("shop"), "orders");
        assert_eq!(
            (id.namespace.as_str(), id.name.as_str()),
            ("mysql://db:3306", "shop.orders")
        );
        let mssql = SourceNaming {
            namespace: format!("mssql://{}", host_port("db", 1433)),
            database: Some("app".into()),
        };
        assert_eq!(mssql.input(Some("dbo"), "orders").name, "app.dbo.orders");
    }

    #[test]
    fn dataset_naming_kafka_resolves_the_topic_per_table_like_the_sink() {
        let mut naming = naming(
            "[sink]\ntype = \"kafka\"\nbrokers = \"localhost:9092,b2:9092\"\ntopic = \"cdc.${schema}.${table}\"",
            "",
        );
        assert_eq!(
            outputs(&mut naming, RouteTarget::Default, "orders"),
            [("kafka://localhost:9092/cdc.public.orders".to_string(), true)]
        );
    }

    #[test]
    fn dataset_naming_http_keeps_origin_and_path_and_drops_the_query() {
        let mut naming = naming(
            "[sink]\ntype = \"http\"\nurl = \"https://hooks.example.com/cdc?token=abc\"",
            "",
        );
        assert_eq!(
            outputs(&mut naming, RouteTarget::Default, "orders"),
            [("https://hooks.example.com:443//cdc".to_string(), true)]
        );
    }

    #[test]
    fn dataset_naming_fan_reports_each_child_and_stdout_none() {
        let mut naming = naming(
            r#"[sink]
type = "fan_out"
[[sink.sinks]]
type = "stdout"
[[sink.sinks]]
type = "file_jsonl"
path = "/var/cdc/out.jsonl"
"#,
            "",
        );
        assert_eq!(
            outputs(&mut naming, RouteTarget::Default, "orders"),
            [("file//var/cdc/out.jsonl".to_string(), true)]
        );
    }

    #[test]
    fn dataset_naming_routes_map_to_their_named_sinks() {
        let mut naming = naming(
            r#"[sink]
type = "stdout"
[[sinks]]
name = "lake"
type = "file_jsonl"
path = "/lake/orders.jsonl"
[[pipeline.routes]]
table_pattern = "public.orders"
sink = "lake"
"#,
            "",
        );
        assert_eq!(
            outputs(&mut naming, RouteTarget::Route(0), "orders"),
            [("file//lake/orders.jsonl".to_string(), true)]
        );
        assert!(outputs(&mut naming, RouteTarget::Default, "orders").is_empty());
    }

    #[test]
    fn dataset_naming_snowflake_names_the_pipe_and_carries_no_columns() {
        let mut naming = naming(
            r#"[sink]
type = "snowflake"
account_url = "https://myorg-myaccount.snowflakecomputing.com"
account = "MYORG-MYACCOUNT"
user = "CDC_SVC"
database = "CDC"
schema = "PUBLIC"
pipe = "EVENTS_PIPE"
[sink.auth]
type = "programmatic_access_token"
token = { env = "CDC_TEST_SOURCE_PASSWORD" }
"#,
            "",
        );
        assert_eq!(
            outputs(&mut naming, RouteTarget::Default, "orders"),
            [(
                "snowflake://myorg-myaccount/CDC.PUBLIC.EVENTS_PIPE".to_string(),
                false
            )]
        );
    }

    #[test]
    fn dataset_naming_iceberg_names_each_typed_table_and_the_event_log() {
        let config = |layout: &str| {
            format!(
                r#"[sink]
type = "iceberg"
namespace = "cdc"
{layout}
[sink.catalog.rest]
uri = "https://catalog.example.com"
warehouse = "s3://lake/warehouse"
"#
            )
        };
        let one = |naming: &mut Naming| {
            let mut out = Vec::new();
            naming.outputs(
                RouteTarget::Default,
                Some("public"),
                "orders",
                &[],
                &mut out,
            );
            let [output] = out.as_slice() else {
                panic!("one output: {out:?}")
            };
            output.clone()
        };
        let typed = one(&mut naming(&config(""), ""));
        assert_eq!(typed.id.namespace, "https://catalog.example.com");
        assert_eq!(typed.id.name, "cdc.public_orders");
        assert!(
            typed.carries_columns,
            "a typed table keeps the row's columns by name"
        );
        assert_eq!(
            typed.catalog.as_ref().map(|c| c.kind.as_str()),
            Some("rest")
        );

        let log = one(&mut naming(&config("layout = \"event_log\""), ""));
        assert_eq!(log.id.name, "cdc.events");
        assert!(!log.carries_columns);
    }

    #[test]
    fn dataset_naming_zerobus_names_the_unity_catalog_table() {
        let mut naming = naming(
            r#"[sink]
type = "zerobus"
endpoint = "https://1234.zerobus.us-west-2.cloud.databricks.com"
unity_catalog_url = "https://dbc-1234.cloud.databricks.com"
table = "main.cdc.orders"
[sink.auth]
type = "oauth"
client_id = "sp"
client_secret = { env = "CDC_TEST_SOURCE_PASSWORD" }
"#,
            "",
        );
        assert_eq!(
            outputs(&mut naming, RouteTarget::Default, "orders"),
            [(
                "unitycatalog://dbc-1234.cloud.databricks.com/main.cdc.orders".to_string(),
                false
            )]
        );
    }
}
