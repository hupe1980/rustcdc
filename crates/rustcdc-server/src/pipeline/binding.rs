//! Pipeline assembly: build a [`rustcdc::TableRouter`] from configuration.

use crate::config::pipeline::resolve_routes;
use crate::config::schema::AppConfig;
use crate::error::AppError;
use crate::pipeline::router::{self, TableRouter};
use crate::sink::{self, KafkaTransactionHandle, SinkMetricsRegistry};

/// A built router plus whatever the pipeline needs that the router itself erases.
pub struct BuiltRouter {
    pub router: TableRouter,
    /// A share in the sink's Kafka transaction, when exactly one transactional Kafka sink
    /// was built.
    ///
    /// Collected here rather than fetched later because `TableRouter` boxes its sinks as
    /// `BoxedSink`, which exposes only `SinkAdapter` — once a binding is inside the router
    /// there is no way back to its concrete producer. The handle has to be taken on the
    /// way in.
    ///
    /// `None` when there is no transactional Kafka sink, and — deliberately — also when
    /// there is more than one. Two sinks mean two producers, two transactions and no
    /// atomicity across them; the configuration loader rejects that combination for
    /// `effectively_once` rather than letting this silently pick one.
    pub transaction_handle: Option<KafkaTransactionHandle>,
    /// The durable checkpoint every sink built here reads; hand it to `state::build`, which
    /// seeds it from the store and moves it on every save.
    pub durable_checkpoint: crate::state::DurableCheckpoint,
    /// Read handles onto every binding's extended delivery counters.
    ///
    /// Collected here for the same reason as `transaction_handle`: `TableRouter` boxes its
    /// sinks as `BoxedSink`, whose `SinkAdapter::delivery_metrics()` carries four generic
    /// fields. Thirty of this server's metric families have no room in those four and are
    /// unreachable once a binding is inside the router, so the handle is taken on the way
    /// in. Without it those families render as a constant zero and the alert rules that
    /// watch them can never fire.
    pub sink_metrics: SinkMetricsRegistry,
    /// Every fan-out child's own transform chain, labelled with its configuration path,
    /// for `TransformPipeline::with_child_chains`.
    pub child_chains: Vec<(
        String,
        std::sync::Arc<crate::pipeline::transform::RuleChain>,
    )>,
}

/// Build a [`TableRouter`] from the top-level application configuration.
///
/// * If `config.pipeline.routes` is empty, returns a simple single-sink
///   router wrapping the default `config.sink`.
/// * If routes are configured, also builds the named sinks from
///   `config.sinks` and compiles the routing table.
///
/// Returns a configuration error if:
/// * A route references a sink name not present in `config.sinks`.
/// * A `[[sinks]]` entry is declared that no route references.
/// * A glob pattern in a route is syntactically invalid.
pub async fn build_router(config: &AppConfig) -> Result<BuiltRouter, AppError> {
    let named = resolve_routes(&config.pipeline.routes, &config.sinks)?;

    // Each sink preflights the topics *it* will be asked for, not the pipeline's whole
    // table list. A named sink behind `table_pattern = "public.orders"` that demanded a
    // topic for `public.customers` — a table routed elsewhere — would fail startup over
    // a topic that will never receive an event. The same holds for a table the transforms
    // drop or rename, and for the schema events a connector writes per table: whether
    // they reach a sink is the transforms' decision, and where they go is the routes'.
    let (default_probes, route_probes) = crate::pipeline::transform::PreflightProbes::for_tables(
        &sink::SinkBuildContext::known_tables_from_config(config),
    )
    .through_pipeline(
        &config.pipeline.transform_runtime,
        &config.pipeline.transforms,
    )
    .split(&config.pipeline.routes);
    let durable_checkpoint = crate::state::DurableCheckpoint::default();
    let source_identity = crate::lineage::source_identity(config);
    let pipeline = pipeline_fingerprint(config)?;
    let child_chains = sink::ChildChains::default();
    let context_for = |path: String, probes: crate::pipeline::transform::PreflightProbes| {
        sink::SinkBuildContext::new(config.runtime.max_event_bytes)
            .with_preflight(probes)
            .with_path(path)
            .with_child_chains(std::sync::Arc::clone(&child_chains))
            .with_durable_checkpoint(durable_checkpoint.clone())
            .with_source_identity(source_identity.clone())
            .with_pipeline(pipeline)
    };
    let take_chains = || {
        std::mem::take(
            &mut *child_chains
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    };

    // Always build the default sink binding.
    let default_binding = sink::build_binding(
        &config.sink,
        &context_for("sink".to_string(), default_probes),
    )
    .await?;
    let mut sink_metrics = SinkMetricsRegistry::default();
    sink_metrics.register(default_binding.metrics_handle());

    if config.pipeline.routes.is_empty() {
        let transaction_handle = default_binding.transaction_handle();
        return Ok(BuiltRouter {
            router: router::single(default_binding),
            transaction_handle,
            durable_checkpoint,
            sink_metrics,
            child_chains: take_chains(),
        });
    }

    let mut routes = Vec::with_capacity(named.len());
    for ((route, sink_config), probes) in config.pipeline.routes.iter().zip(named).zip(route_probes)
    {
        let binding = sink::build_binding(
            sink_config,
            &context_for(format!("sinks.{}", route.sink), probes),
        )
        .await?;
        sink_metrics.register(binding.metrics_handle());
        routes.push((route.table_pattern.clone(), binding));
    }

    // Exactly one, or none. See `BuiltRouter::transaction_handle` for why more than one is
    // treated as none rather than as a choice.
    let mut handles = std::iter::once(&default_binding)
        .chain(routes.iter().map(|(_, binding)| binding))
        .filter_map(|binding| binding.transaction_handle());
    let transaction_handle = match (handles.next(), handles.next()) {
        (Some(handle), None) => Some(handle),
        _ => None,
    };

    Ok(BuiltRouter {
        router: router::with_routes(default_binding, routes)?,
        transaction_handle,
        durable_checkpoint,
        sink_metrics,
        child_chains: take_chains(),
    })
}

/// See [`sink::SinkBuildContext::pipeline`]. The release is part of it: another one may send the
/// same change elsewhere under the same configuration.
fn pipeline_fingerprint(config: &AppConfig) -> Result<u64, AppError> {
    use sha2::{Digest as _, Sha256};
    // Through `Value`, whose maps are sorted.
    let described =
        serde_json::to_value((&config.sink, &config.sinks, &config.pipeline)).map_err(|e| {
            AppError::Other(format!(
                "failed to describe the pipeline configuration: {e}"
            ))
        })?;
    let digest = Sha256::new()
        .chain_update(env!("CARGO_PKG_VERSION"))
        .chain_update(described.to_string())
        .finalize();
    Ok(digest
        .iter()
        .take(8)
        .fold(0, |hash, byte| (hash << 8) | u64::from(*byte)))
}

#[cfg(test)]
#[path = "binding_preflight_tests.rs"]
mod preflight_tests;

#[cfg(test)]
mod tests {
    use crate::config::pipeline::RouteConfig;
    use crate::config::sink::{NamedSinkConfig, SinkConfig};
    use crate::pipeline::transform::PreflightProbes;
    use crate::topic::QualifiedTable;

    fn stdout_sink(name: &str) -> NamedSinkConfig {
        NamedSinkConfig {
            name: name.to_string(),
            sink: SinkConfig::Stdout(Default::default()),
        }
    }

    /// The concrete tables among `entries`, the way the config path derives them.
    fn concrete(entries: &[&str]) -> Vec<QualifiedTable> {
        entries
            .iter()
            .filter_map(|entry| QualifiedTable::parse_concrete(entry))
            .collect()
    }

    fn split(entries: &[&str], routes: &[RouteConfig]) -> (PreflightProbes, Vec<PreflightProbes>) {
        PreflightProbes::for_tables(&concrete(entries)).split(routes)
    }

    fn names(probes: &PreflightProbes) -> Vec<String> {
        probes
            .row_tables()
            .iter()
            .map(QualifiedTable::display)
            .collect()
    }

    fn route(pattern: &str, sink: &str) -> RouteConfig {
        RouteConfig {
            table_pattern: pattern.to_string(),
            sink: sink.to_string(),
        }
    }

    /// The defect: a `[[sinks]]` entry no route referenced was *built* — Kafka producer,
    /// HTTP client, TLS handshake — and then dropped at the end of `build_router`. An
    /// operator who mistyped a route's `sink` name got a pipeline that started cleanly
    /// and ignored the sink they had configured.
    #[test]
    fn a_declared_sink_that_no_route_references_is_refused() {
        let sinks = vec![stdout_sink("archive"), stdout_sink("forgotten")];
        let routes = vec![route("public.*", "archive")];

        let err = super::resolve_routes(&routes, &sinks)
            .expect_err("an unreferenced named sink must be refused");
        let message = err.to_string();
        assert!(message.contains("forgotten"), "{message}");
        assert!(!message.contains("archive"), "{message}");
    }

    #[test]
    fn a_route_naming_a_missing_sink_is_refused_before_anything_is_built() {
        let sinks = vec![stdout_sink("archive")];
        let routes = vec![route("public.*", "arcive")];

        let err = super::resolve_routes(&routes, &sinks).expect_err("typo must be refused");
        assert!(err.to_string().contains("arcive"), "{err}");
    }

    /// Two routes cannot share one binding. Without this check the second route silently
    /// loses its sink to the first: `named_sink_map.remove` has already consumed it, so the
    /// pipeline reports "unknown sink" for a sink that is plainly declared.
    #[test]
    fn two_routes_referencing_one_sink_are_refused_with_the_real_reason() {
        let sinks = vec![stdout_sink("archive")];
        let routes = vec![route("public.*", "archive"), route("audit.*", "archive")];

        let err = super::resolve_routes(&routes, &sinks).expect_err("sharing must be refused");
        let message = err.to_string();
        assert!(message.contains("exactly one route"), "{message}");
    }

    /// A sink must preflight the topics *it* will be asked for.
    ///
    /// Giving every sink the pipeline's whole table list would make a named Kafka sink
    /// behind `table_pattern = "public.orders"` demand a topic for `billing.invoices` —
    /// a table routed somewhere else — and fail startup over a topic that will never
    /// receive an event.
    #[test]
    fn each_sink_preflights_only_the_tables_its_route_claims() {
        let (default, per_route) = split(
            &["public.orders", "public.customers", "billing.invoices"],
            &[route("public.orders", "a"), route("billing.*", "b")],
        );

        assert_eq!(names(&per_route[0]), vec!["public.orders"]);
        assert_eq!(names(&per_route[1]), vec!["billing.invoices"]);
        // Everything no route claims falls to the default sink, exactly as the router
        // itself falls through.
        assert_eq!(names(&default), vec!["public.customers"]);
    }

    /// First match wins, in both the router and this split. A later route that also
    /// matches must not steal the table from the earlier one.
    #[test]
    fn the_table_split_follows_the_routers_first_match_wins_order() {
        let (default, per_route) = split(
            &["public.orders"],
            &[route("public.orders", "a"), route("public.*", "b")],
        );
        assert_eq!(names(&per_route[0]), vec!["public.orders"]);
        assert!(names(&per_route[1]).is_empty());
        assert!(names(&default).is_empty());
    }

    /// `table_include_list` takes glob patterns, so it cannot be rendered into topic
    /// names wholesale. Only its concrete entries contribute.
    /// `table_include_list` takes glob patterns, so it cannot be rendered into topic
    /// names wholesale — and a patterned entry must not silently become a table.
    #[test]
    fn a_glob_entry_contributes_no_preflight_table_and_reaches_no_route() {
        // `concrete` applies the same filter the config path does.
        let (_, per_route) = split(
            &["public.orders", "public.tmp_*"],
            &[route("public.*", "a")],
        );
        assert_eq!(names(&per_route[0]), vec!["public.orders"]);
    }

    #[test]
    fn a_routeless_pipeline_with_no_named_sinks_is_accepted() {
        super::resolve_routes(&[], &[]).expect("the single-sink shape stays valid");
    }

    /// The regression this whole side channel exists for.
    ///
    /// Reading counters back through `TableRouter` would go through
    /// `SinkAdapter::delivery_metrics()`, which carries four generic fields. Thirty families
    /// — every HTTP status class, both retry histograms, pending bytes, the Iceberg
    /// counters, Kafka OAUTHBEARER token health — have no room in those four and would
    /// render a constant zero, and the shipped alert rules on them could never fire.
    ///
    /// The assertion is deliberately on `http_requests_total`, which is **not**
    /// representable in `rustcdc::sink::SinkDeliveryMetrics`: reverting to the router path
    /// puts it back to zero and fails this test. Asserting on `retries_total` would not —
    /// that field fits the router path.
    #[tokio::test]
    async fn extended_sink_counters_reach_the_registry_through_the_router() {
        use rustcdc::core::{Event, Operation, SourceMetadata};
        use rustcdc::sink::SinkAdapter as _;

        // Port 1 on loopback is reserved and never listening, so the request is refused
        // immediately and the sink's own accounting records a real attempt.
        let unreachable: SinkConfig = serde_json::from_value(serde_json::json!({
            "type": "http",
            "url": "http://127.0.0.1:1/events",
            "batch_max_events": 1,
            "max_retries": 0,
            "backoff_initial_ms": 1,
            "backoff_max_ms": 1,
        }))
        .expect("http sink config");

        let binding =
            crate::sink::build_binding(&unreachable, &crate::sink::SinkBuildContext::new(1 << 20))
                .await
                .expect("http binding");
        let mut registry = super::SinkMetricsRegistry::default();
        registry.register(binding.metrics_handle());

        assert_eq!(
            registry.snapshot().http_requests_total,
            0,
            "nothing has been sent yet"
        );

        // Everything from here on goes through `BoxedSink`, exactly as the run loop does.
        let mut router = crate::pipeline::router::single(binding);
        let event = Event::builder("orders", Operation::Insert)
            .after(serde_json::json!({"id": 1}))
            .source(SourceMetadata::new("postgres", "0/16B6A70", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build();
        let _ = router.send(&event).await;
        let _ = router.flush().await;

        let snapshot = registry.snapshot();
        assert!(
            snapshot.http_requests_total > 0,
            "the HTTP request counter must survive the BoxedSink erasure: {snapshot:?}"
        );
        // `max_retries = 0`, so the first attempt is also the last. Classification used to
        // live inside the `attempt < max_retries` branch, which meant the attempt that
        // actually failed the batch was never counted — at `max_retries = 0` that was
        // every attempt, and all eight status/error-class families stayed at zero however
        // hard the endpoint failed.
        assert_eq!(
            snapshot.retryable_error_other_total, 1,
            "the give-up attempt is an observation and must be classified: {snapshot:?}"
        );
    }
}
