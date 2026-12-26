use rustcdc::outbox::OutboxTransform;
use rustcdc::schema_history::{ColumnDef, TableSchema};
use rustcdc::transform::{KeyGuard, ShapeGuard, UnmatchedRule, json_object};
use rustcdc::wasm::{
    TransformResult, WasmConfig as RustcdcWasmConfig, WasmRuntime, WasmRuntimeMetrics,
};
use rustcdc::{
    BeforeImage, CapturedDdl, Error, Event, FieldMappingConfig, FieldMappingTransform,
    MaskHashConfig, MaskHashTransform, MaskRule, Operation, Result, fingerprint_event_stable,
};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::config::pipeline::MaskRuleConfig;
use crate::config::schema::{
    TransformActionConfig, TransformKeySource, TransformMetadataField, TransformRuleConfig,
    TransformRuntimeConfig, TransformRuntimeMode, TransformWhenConfig,
};
use crate::topic::QualifiedTable;

pub struct TransformPipeline {
    rules: RuleChain,
    /// Each fan-out child's own chain, labelled `sink.sinks[i]`. Held here only so their
    /// never-matched rules are reported with the pipeline's; the fan-out applies them.
    child_chains: Vec<(String, Arc<RuleChain>)>,
    runtime: TransformRuntime,
    /// Applied after the rules, so a narrowed shape is known for what it is.
    row_shapes: crate::runtime::row_shapes::RowShapeDeliveryPlan,
    /// Set when `[lineage]` is: the delivery path then notes where each row came from.
    lineage: Option<crate::lineage::Lineage>,
    /// `runtime.transform_error_policy`, for the pipeline's rules and every child chain.
    error_policy: crate::config::schema::RuntimeTransformErrorPolicy,
}

/// Compiled native rules: the pipeline's `[[pipeline.transforms]]`, or one fan-out child's
/// `[[sink.sinks.transforms]]`. One type for both, so a rule means the same thing wherever
/// it is written.
pub struct RuleChain {
    rules: Vec<CompiledRule>,
}

impl std::fmt::Debug for RuleChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.rules.iter().map(|rule| &rule.name))
            .finish()
    }
}

impl RuleChain {
    /// Build every action once, resolving mask keys, so a broken rule fails at startup.
    pub fn compile(rules: Vec<TransformRuleConfig>) -> Result<Self> {
        Ok(Self {
            rules: compile_rules(rules)?,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// Apply the rules; `None` when one drops the event.
    ///
    /// The envelope is validated after the rules, and the row's shape claim is released
    /// when they changed its columns.
    pub fn apply(&self, event: Event) -> Result<Option<Event>> {
        self.apply_observed(event, |_| {})
    }

    /// [`apply`](Self::apply), telling `matched` the name of every rule whose `when` holds.
    pub fn apply_observed(&self, event: Event, matched: impl FnMut(&str)) -> Result<Option<Event>> {
        if self.rules.is_empty() {
            return Ok(Some(event));
        }
        let shape = ShapeGuard::capture(&event);
        let Some(event) = apply_rules_observed(event, &self.rules, matched)? else {
            return Ok(None);
        };
        let mut event = finalize_transformed(event)?;
        shape.release(&mut event);
        Ok(Some(event))
    }

    /// Patterns that never matched, each named `{rule}/{stage}`: the operator greps for the
    /// name they wrote, not for the stage's.
    pub fn unmatched_rules(&self) -> Vec<UnmatchedRule> {
        self.rules
            .iter()
            .flat_map(|rule| {
                let actions = rule.actions.iter().flat_map(|action| match &action.kind {
                    CompiledAction::Native {
                        transform,
                        warn_on_unmatched: true,
                    } => transform.unmatched_rules(),
                    CompiledAction::Filter(filter) => filter.unmatched(),
                    _ => Vec::new(),
                });
                rule.when
                    .unmatched()
                    .into_iter()
                    .chain(actions)
                    .map(|mut unmatched| {
                        unmatched.transform = format!("{}/{}", rule.name, unmatched.transform);
                        unmatched
                    })
            })
            .collect()
    }
}

/// A fan-out child's chain, in the shape the library's fan-out applies.
#[derive(Debug)]
pub struct ChildChain(pub Arc<RuleChain>);

impl rustcdc::transform::Transform for ChildChain {
    fn apply(&self, event: &mut Event) -> Result<bool> {
        match self.0.apply(std::mem::take(event))? {
            Some(shaped) => {
                *event = shaped;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn name(&self) -> &str {
        "transforms"
    }
}

/// A transform rule with its actions built once, at startup.
struct CompiledRule {
    name: String,
    when: When,
    actions: Vec<NamedAction>,
}

struct NamedAction {
    /// `transform rule 'redact_pii' (mask)`, for errors.
    label: String,
    kind: CompiledAction,
}

enum CompiledAction {
    /// An action implemented directly against the event payload.
    Inline(TransformActionConfig),
    Filter(Filter),
    /// A prebuilt rustcdc stage (masking, field mapping, outbox).
    ///
    /// Kept rather than rebuilt per event: `MaskHashTransform` counts per-rule hits so an
    /// operator can find a rule that never fires.
    Native {
        transform: Box<dyn rustcdc::transform::Transform>,
        /// Report this stage's never-matched rules.
        warn_on_unmatched: bool,
    },
}

/// Names a rule selects by, remembering which of them ever matched.
///
/// A name that never matches fails open: the rule it belongs to does nothing, or a filter
/// drops what it was meant to keep, and neither is an error.
struct Names {
    patterns: Vec<(String, AtomicBool)>,
    matches: fn(&str, &str) -> bool,
}

impl Names {
    /// Table patterns, matched like `[[pipeline.routes]]`: a case-insensitive glob on
    /// `schema.table`, where a pattern without a schema matches the table in any.
    fn tables(patterns: Vec<String>) -> Self {
        Self::new(patterns, rustcdc::pipeline::table_matches)
    }

    /// Schema and operation names, matched whole and ignoring case.
    fn exact(names: Vec<String>) -> Self {
        Self::new(names, |name, value| name.eq_ignore_ascii_case(value))
    }

    fn new(patterns: Vec<String>, matches: fn(&str, &str) -> bool) -> Self {
        Self {
            patterns: patterns
                .into_iter()
                .map(|pattern| (pattern, AtomicBool::new(false)))
                .collect(),
            matches,
        }
    }

    /// Whether any pattern matches. All are tried, so that one overlapped by an earlier
    /// pattern is not reported as dead.
    fn any(&self, value: &str) -> bool {
        let mut found = false;
        for (pattern, hit) in &self.patterns {
            if (self.matches)(pattern, value) {
                hit.store(true, Ordering::Relaxed);
                found = true;
            }
        }
        found
    }

    /// An empty list admits everything.
    fn admits(&self, value: &str) -> bool {
        self.patterns.is_empty() || self.any(value)
    }

    /// Whether some pattern has matched, or there is none to match.
    fn ever_admitted(&self) -> bool {
        self.patterns.is_empty()
            || self
                .patterns
                .iter()
                .any(|(_, hit)| hit.load(Ordering::Relaxed))
    }

    fn unmatched(&self, kind: &str, field: &str) -> Vec<UnmatchedRule> {
        self.patterns
            .iter()
            .filter(|(_, hit)| !hit.load(Ordering::Relaxed))
            .map(|(name, _)| {
                UnmatchedRule::new(kind, kind, format!("{field} = {name}"), consequence(kind))
            })
            .collect()
    }
}

fn consequence(kind: &str) -> &'static str {
    match kind {
        "filter" => {
            "Nothing this name was meant to keep is being delivered — check for a typo, or a \
             table renamed upstream or by an earlier rule."
        }
        _ => {
            "The rule's actions are not applied to these events — check for a typo, or a table \
             renamed upstream or by an earlier rule. A mask that does not run ships its \
             columns in clear text."
        }
    }
}

/// A rule's `when`: an empty list matches everything.
struct When {
    tables: Names,
    schemas: Names,
    ops: Names,
}

impl When {
    fn compile(when: TransformWhenConfig) -> Self {
        Self {
            tables: Names::tables(when.tables),
            schemas: Names::exact(when.schemas),
            ops: Names::exact(when.ops),
        }
    }

    fn matches(&self, event: &Event) -> bool {
        admits_table(&self.tables, event)
            && self.schemas.admits(event.schema.as_deref().unwrap_or(""))
            && self.ops.admits(event.op.to_str())
    }

    /// Tables are consulted first, then schemas, then operations, so a list is judged only
    /// once the ones before it have admitted an event.
    ///
    /// Operation names are checked at load, so one that has not occurred is no typo: only a
    /// rule none of whose operations ever occurred is reported, as one entry.
    fn unmatched(&self) -> Vec<UnmatchedRule> {
        let mut unmatched =
            names_unmatched("when", &self.tables, &self.schemas, ["tables", "schemas"]);
        if self.tables.ever_admitted() && self.schemas.ever_admitted() && !self.ops.ever_admitted()
        {
            let ops: Vec<&str> = self
                .ops
                .patterns
                .iter()
                .map(|(op, _)| op.as_str())
                .collect();
            unmatched.push(UnmatchedRule::new(
                "when",
                "when",
                format!("ops = {}", ops.join(", ")),
                consequence("when"),
            ));
        }
        unmatched
    }
}

fn names_unmatched(
    kind: &str,
    tables: &Names,
    schemas: &Names,
    [table_field, schema_field]: [&str; 2],
) -> Vec<UnmatchedRule> {
    let mut unmatched = tables.unmatched(kind, table_field);
    if tables.ever_admitted() {
        unmatched.extend(schemas.unmatched(kind, schema_field));
    }
    unmatched
}

struct Filter {
    include_tables: Names,
    include_schemas: Names,
    include_ops: Names,
    exclude_ops: Names,
}

impl Filter {
    fn keeps(&self, event: &Event) -> bool {
        let op = event.op.to_str();
        admits_table(&self.include_tables, event)
            && self
                .include_schemas
                .admits(event.schema.as_deref().unwrap_or(""))
            && self.include_ops.admits(op)
            && !self.exclude_ops.any(op)
    }

    fn unmatched(&self) -> Vec<UnmatchedRule> {
        names_unmatched(
            "filter",
            &self.include_tables,
            &self.include_schemas,
            ["include_tables", "include_schemas"],
        )
    }
}

/// Only a rule that names tables pays for the qualified name.
fn admits_table(tables: &Names, event: &Event) -> bool {
    tables.patterns.is_empty() || tables.any(&event.qualified_table_name())
}

fn compile_rules(rules: Vec<TransformRuleConfig>) -> Result<Vec<CompiledRule>> {
    rules
        .into_iter()
        .map(|rule| {
            let actions = rule
                .actions
                .into_iter()
                .map(|action| {
                    Ok(NamedAction {
                        label: format!(
                            "transform rule '{}' ({})",
                            rule.name,
                            action_label(&action)
                        ),
                        kind: compile_action(&rule.name, action)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(CompiledRule {
                name: rule.name,
                when: When::compile(rule.when),
                actions,
            })
        })
        .collect()
}

fn compile_action(rule_name: &str, action: TransformActionConfig) -> Result<CompiledAction> {
    match action {
        TransformActionConfig::Mask {
            rules,
            default_rule,
            warn_on_unmatched,
        } => {
            let mut config = MaskHashConfig {
                default_rule: mask_rule(rule_name, "default_rule", default_rule)?,
                ..MaskHashConfig::default()
            };
            for (path, rule) in rules {
                let compiled = mask_rule(rule_name, &path, rule)?;
                config.mask_rules.insert(path, compiled);
            }
            // Fallible: `Truncate(0)`, `Redact("")` and an empty rule path are rejected
            // here. All three make the masking *invisible* rather
            // than merely useless — an empty string is indistinguishable downstream from
            // a genuinely empty column.
            let transform = MaskHashTransform::new(config).map_err(|e| {
                Error::ConfigError(format!(
                    "transform rule '{rule_name}' mask action is invalid: {e}"
                ))
            })?;
            Ok(CompiledAction::Native {
                transform: Box::new(transform),
                warn_on_unmatched,
            })
        }
        TransformActionConfig::FieldMapping {
            copy,
            rename,
            set,
            remove,
            strict,
        } => {
            let config = FieldMappingConfig {
                copy: copy.into_iter().map(|[a, b]| (a, b)).collect(),
                rename: rename.into_iter().map(|[a, b]| (a, b)).collect(),
                set_literals: set.into_iter().collect(),
                remove,
                strict,
            };
            let transform = FieldMappingTransform::new(config).map_err(|e| {
                Error::ConfigError(format!(
                    "transform rule '{rule_name}' field_mapping action is invalid: {e}"
                ))
            })?;
            Ok(CompiledAction::Native {
                transform: Box::new(transform),
                warn_on_unmatched: true,
            })
        }
        TransformActionConfig::Outbox { table } => Ok(CompiledAction::Native {
            transform: Box::new(OutboxTransform::new(table)),
            warn_on_unmatched: true,
        }),
        TransformActionConfig::Filter {
            include_tables,
            include_schemas,
            include_ops,
            exclude_ops,
        } => Ok(CompiledAction::Filter(Filter {
            include_tables: Names::tables(include_tables),
            include_schemas: Names::exact(include_schemas),
            include_ops: Names::exact(include_ops),
            exclude_ops: Names::exact(exclude_ops),
        })),
        other => Ok(CompiledAction::Inline(other)),
    }
}

fn mask_rule(rule_name: &str, path: &str, rule: MaskRuleConfig) -> Result<MaskRule> {
    // Resolve the secret at startup so an unset environment variable fails here rather
    // than on the first event that happens to carry the field — a masking rule that
    // fails late has already let unmasked events through.
    let check_key = |secret: &rustcdc::SecretString| -> Result<()> {
        secret.expose_secret().map(|_| ()).map_err(|e| {
            Error::ConfigError(format!(
                "transform rule '{rule_name}' mask path '{path}': key could not be \
                 resolved: {e}"
            ))
        })
    };
    Ok(match rule {
        MaskRuleConfig::Passthrough => MaskRule::Passthrough,
        MaskRuleConfig::UnsaltedSha256 => MaskRule::UnsaltedSha256,
        MaskRuleConfig::Redact { placeholder } => MaskRule::Redact(placeholder),
        MaskRuleConfig::Null => MaskRule::Null,
        MaskRuleConfig::Truncate { keep } => MaskRule::Truncate(keep),
        MaskRuleConfig::HmacSha256 { key } => {
            check_key(&key)?;
            MaskRule::HmacSha256(key)
        }
        MaskRuleConfig::Encrypt { key } => {
            check_key(&key)?;
            MaskRule::Encrypt(key)
        }
        MaskRuleConfig::Decrypt { key } => {
            check_key(&key)?;
            MaskRule::Decrypt(key)
        }
    })
}

impl std::fmt::Debug for TransformPipeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let runtime_label = match &self.runtime {
            TransformRuntime::Native => "Native",
            TransformRuntime::Wasm(..) => "Wasm",
        };
        f.debug_struct("TransformPipeline")
            .field("rules", &self.rules)
            .field("child_chains", &self.child_chains.len())
            .field("runtime", &runtime_label)
            .finish()
    }
}

enum TransformRuntime {
    Native,
    /// Shared with the task each guest call runs on.
    Wasm(Arc<WasmRuntime>),
}

impl TransformPipeline {
    /// Build a `TransformPipeline` from configuration.
    ///
    /// For `mode = "wasm"` this loads the module and builds every instance, so a module that
    /// breaks the ABI, does not fit its limits or fails its `init` stops the server here.
    pub fn from_config(
        runtime_cfg: TransformRuntimeConfig,
        rules: Vec<TransformRuleConfig>,
    ) -> Result<Self> {
        let runtime = match runtime_cfg.mode {
            TransformRuntimeMode::Native => TransformRuntime::Native,
            TransformRuntimeMode::Wasm => {
                let cfg = &runtime_cfg.wasm;
                let module_path = cfg.module_path.as_ref().ok_or_else(|| {
                    Error::ConfigError(
                        "transform_runtime.wasm.module_path must be set when mode = \"wasm\""
                            .to_string(),
                    )
                })?;
                TransformRuntime::Wasm(Arc::new(WasmRuntime::new_with_config(RustcdcWasmConfig {
                    module_path: module_path.clone(),
                    timeout_ms: cfg.timeout_ms,
                    max_memory_bytes: cfg.max_memory_bytes,
                    max_event_bytes: cfg.max_event_bytes,
                    instance_pool_size: cfg.instance_pool_size,
                    fuel_async_yield_interval: cfg.fuel_yield_interval,
                })?))
            }
        };

        Ok(Self {
            rules: RuleChain::compile(rules)?,
            child_chains: Vec::new(),
            error_policy: Default::default(),
            runtime,
            row_shapes: crate::runtime::row_shapes::RowShapeDeliveryPlan::default(),
            lineage: None,
        })
    }

    /// The pipeline `run` builds: the configured rules and runtime, every fan-out child's
    /// chain from `build_router`, and `runtime.transform_error_policy`.
    pub fn for_run(
        config: &crate::config::schema::AppConfig,
        child_chains: Vec<(String, Arc<RuleChain>)>,
    ) -> Result<Self> {
        Ok(Self::from_config(
            config.pipeline.transform_runtime.clone(),
            config.pipeline.transforms.clone(),
        )?
        .with_child_chains(child_chains)
        .with_error_policy(config.runtime.transform_error_policy))
    }

    /// Deliver row shapes per `runtime.row_shape`, recording them for `GET /schemas/{id}`.
    #[must_use]
    pub fn with_row_shapes(
        mut self,
        plan: crate::runtime::row_shapes::RowShapeDeliveryPlan,
    ) -> Self {
        self.row_shapes = plan;
        self
    }

    pub fn row_shapes(&self) -> &crate::runtime::row_shapes::RowShapeDeliveryPlan {
        &self.row_shapes
    }

    /// Report delivered flows to `lineage` once their batch is committed.
    #[must_use]
    pub fn with_lineage(mut self, lineage: Option<crate::lineage::Lineage>) -> Self {
        self.lineage = lineage;
        self
    }

    pub fn lineage(&self) -> Option<&crate::lineage::Lineage> {
        self.lineage.as_ref()
    }

    /// Every configured rule that has never matched, across every stage.
    ///
    /// Transform rules match by pattern against a permissive default, so a typo or a
    /// renamed column disables one **silently** and nothing errors. The consequence
    /// differs per stage and is carried on each entry: a mask rule that never fires
    /// means a column is shipping in clear text; a route rule that never fires means
    /// events are going to the default destination.
    ///
    /// Exported as `rustcdc_transform_rules_unmatched` — emitted only for rules that
    /// are unmatched, so the metric's absence is the healthy state and `> 0` is a
    /// complete alert rule.
    pub fn unmatched_rules(&self) -> Vec<UnmatchedRule> {
        let children = self.child_chains.iter().flat_map(|(label, chain)| {
            chain
                .unmatched_rules()
                .into_iter()
                .map(move |mut unmatched| {
                    unmatched.transform = format!("{label}/{}", unmatched.transform);
                    unmatched
                })
        });
        self.rules
            .unmatched_rules()
            .into_iter()
            .chain(children)
            .collect()
    }

    /// What a failing transform does: halt the pipeline, or dead-letter the event.
    #[must_use]
    pub fn with_error_policy(
        mut self,
        policy: crate::config::schema::RuntimeTransformErrorPolicy,
    ) -> Self {
        self.error_policy = policy;
        self
    }

    /// Whether a failing transform is dead-lettered rather than halting.
    pub fn dead_letters_failures(&self) -> bool {
        self.error_policy == crate::config::schema::RuntimeTransformErrorPolicy::DeadLetter
    }

    /// Report each fan-out child's chain with the pipeline's rules.
    #[must_use]
    pub fn with_child_chains(mut self, chains: Vec<(String, Arc<RuleChain>)>) -> Self {
        self.child_chains = chains;
        self
    }

    /// Log a WARN naming every never-matched rule. Returns how many were reported.
    ///
    /// Call at shutdown, where the counters cover the whole run. Prefer the
    /// `rustcdc_transform_rules_unmatched` metric for alerting — a log line at
    /// shutdown is something an operator has to go looking for.
    pub fn report_unmatched_rules(&self) -> usize {
        let unmatched = self.unmatched_rules();
        if unmatched.is_empty() {
            return 0;
        }
        for rule in &unmatched {
            tracing::warn!(
                transform = %rule.transform,
                kind = %rule.kind,
                rule = %rule.rule,
                consequence = %rule.consequence,
                "transform rule never matched"
            );
        }
        unmatched.len()
    }

    /// The WASM runtime's counters, or `None` in native mode.
    pub fn wasm_metrics(&self) -> Option<WasmRuntimeMetrics> {
        match &self.runtime {
            TransformRuntime::Wasm(runtime) => Some(runtime.metrics()),
            TransformRuntime::Native => None,
        }
    }

    /// How many events are worth transforming at once: one per WASM instance. The native
    /// rules never wait, so more than one would only add bookkeeping.
    pub(crate) fn concurrency(&self) -> usize {
        match &self.runtime {
            TransformRuntime::Native => 1,
            TransformRuntime::Wasm(runtime) => runtime.metrics().instance_pool_size.max(1),
        }
    }

    /// Transform `arrived`, which stays the caller's: a retry of the batch starts from it, and
    /// a dead letter names it. Copied only when something may change it.
    pub async fn apply<'e>(&self, arrived: &'e Event) -> Result<Option<Cow<'e, Event>>> {
        let event = if self.rules.is_empty() {
            Cow::Borrowed(arrived)
        } else {
            match self.rules.apply(arrived.clone())? {
                Some(event) => Cow::Owned(event),
                None => return Ok(None),
            }
        };
        let TransformRuntime::Wasm(runtime) = &self.runtime else {
            return Ok(Some(event));
        };
        let event = event.into_owned();
        let key = KeyGuard::capture(&event);
        // A guest call occupies its thread, and the prepare stage polls every event from one
        // task: only a task per call lets the pool's instances run at the same time.
        let runtime = Arc::clone(runtime);
        let mut call = tokio::task::JoinSet::new();
        call.spawn(async move { runtime.transform(&event).await });
        let result = match call.join_next().await {
            Some(joined) => joined
                .map_err(|e| Error::StateError(format!("WASM transform task failed: {e}")))??,
            None => {
                return Err(Error::StateError(
                    "WASM transform task vanished".to_string(),
                ));
            }
        };
        match result {
            TransformResult::Ok(transformed) => {
                key.check("WASM module", &transformed)?;
                let mut transformed = finalize_transformed(*transformed)?;
                // A module can rewrite any value under any name, which no comparison of
                // column names can see; and whatever shape it returns is its own claim,
                // not one a connector made.
                transformed.shape = None;
                Ok(Some(Cow::Owned(transformed)))
            }
            TransformResult::Filtered => Ok(None),
        }
    }
}

/// Post-transform envelope hygiene: reconcile the availability lists with the
/// (possibly rewritten) payloads, then fail fast on a contract violation.
///
/// Runs only when a native rule or WASM module actually touched the event, so the
/// pass-through hot path stays validation-free. A rejected event is surfaced as a
/// transform error and handled by the configured `TransformErrorPolicy` — far better
/// than shipping a self-contradictory envelope that a correct downstream consumer
/// must refuse.
fn finalize_transformed(mut event: Event) -> Result<Event> {
    reconcile_availability_lists(&mut event);
    event.validate().map_err(|errors| {
        Error::TransformError(format!(
            "transform produced an invalid event envelope for table '{}': {errors}",
            event.table
        ))
    })?;
    Ok(event)
}

/// Drop the entries of `unavailable_columns` (the event's, and `BeforeImage::Full`'s) for columns a
/// transform has filled. The payload now carries a value, and `Event::validate()` rejects a column
/// that is present *and* listed.
///
/// A key-only image has no such list: it omits its non-key columns by design.
fn reconcile_availability_lists(event: &mut Event) {
    if !event.unavailable_columns.is_empty()
        && let Some(Value::Object(after)) = event.after.as_ref()
    {
        event
            .unavailable_columns
            .retain(|column| !after.contains_key(column));
    }
    if let BeforeImage::Full {
        row: Value::Object(before),
        unavailable_columns,
    } = &mut event.before
        && !unavailable_columns.is_empty()
    {
        unavailable_columns.retain(|column| !before.contains_key(column));
    }
}

fn apply_rules(event: Event, rules: &[CompiledRule]) -> Result<Option<Event>> {
    apply_rules_observed(event, rules, |_| {})
}

fn apply_rules_observed(
    event: Event,
    rules: &[CompiledRule],
    mut matched: impl FnMut(&str),
) -> Result<Option<Event>> {
    let key = KeyGuard::capture(&event);
    let mut current = event;

    for rule in rules {
        if !rule.when.matches(&current) {
            continue;
        }
        matched(&rule.name);

        for action in &rule.actions {
            let keep = match &action.kind {
                CompiledAction::Inline(config) => {
                    current = apply_action(current, config)
                        .map_err(|error| error.context(action.label.clone()))?;
                    true
                }
                CompiledAction::Filter(filter) => filter.keeps(&current),
                CompiledAction::Native { transform, .. } => transform
                    .apply(&mut current)
                    .map_err(|error| error.context(action.label.clone()))?,
            };
            if !keep {
                return Ok(None);
            }
            key.check(&action.label, &current)?;
        }
    }

    Ok(Some(current))
}

/// The events a sink can expect, one probe per known table and operation, for its startup
/// preflight: the Kafka sink describes the topic of every table it will be sent.
///
/// Probes go through the same rules the events will, so a sink is asked for the tables its
/// transforms let through, under the names they give: the pipeline's rules for every sink,
/// then a fan-out child's own for that child. A rule that decides by the row's contents
/// (an outbox unwrap names the topic after a payload field) cannot be predicted; the probe
/// shows what a rule does to a row it cannot read.
///
/// The schema-change probe is an `ALTER_TABLE` event published through
/// [`CapturedDdl::to_event`], the same call every connector makes, so a rule that reads the
/// payload (`unwrap` or `flatten` on `result_schema`, a strict field mapping) sees the fields
/// it sees at runtime. A rule that errors on it counts as dropping the schema event: the
/// topic is an extra, and demanding one nothing writes to fails startup. A rule that errors
/// on a row probe keeps the row's table, because real rows reach it whatever the probe saw.
#[derive(Debug, Clone, Default)]
pub struct PreflightProbes {
    rows: Vec<Event>,
    schema_events: Vec<Event>,
}

impl PreflightProbes {
    fn row_probes(tables: &[QualifiedTable]) -> impl Iterator<Item = Event> {
        tables.iter().flat_map(|table| {
            [Operation::Insert, Operation::Update, Operation::Delete]
                .into_iter()
                .map(|op| {
                    let mut event = Event::default();
                    event.op = op;
                    event.table = table.table.clone();
                    event.schema = table.schema.clone();
                    event.after = Some(Value::Object(Map::new()));
                    event
                })
        })
    }

    /// A failed synthetic row cannot prove which route a real row would take.
    /// Startup may still check the original table as a conservative fallback.
    pub(crate) fn predict_rows(tables: &[QualifiedTable], chain: &RuleChain) -> Result<Self> {
        let mut probes = Self::default();
        for row in Self::row_probes(tables) {
            if let Some(shaped) = apply_rules(row, &chain.rules)? {
                probes.rows.push(shaped);
            }
        }
        Ok(probes)
    }

    pub fn for_tables(tables: &[QualifiedTable]) -> Self {
        let rows = Self::row_probes(tables).collect();
        let schema_events = tables
            .iter()
            .map(|table| {
                let mut event = schema_change_probe(table);
                // `to_event` always sets a schema. Keep the configured table's own, so an
                // unqualified entry renders the way its data topic does.
                event.schema = table.schema.clone();
                event
            })
            .collect();
        Self {
            rows,
            schema_events,
        }
    }

    /// The probes after the pipeline's rules.
    ///
    /// Under a WASM runtime no schema event is predicted: the module runs after these
    /// rules, cannot be run here, and may drop or rename schema events, so a topic
    /// predicted without it could fail startup although nothing is ever written to it.
    pub fn through_pipeline(
        &self,
        runtime: &TransformRuntimeConfig,
        rules: &[TransformRuleConfig],
    ) -> Self {
        let Ok(chain) = RuleChain::compile(rules.to_vec()) else {
            // `TransformPipeline::from_config` reports the broken rule at startup.
            return self.clone();
        };
        let mut through = self.through(&chain);
        if runtime.mode == TransformRuntimeMode::Wasm {
            through.schema_events.clear();
        }
        through
    }

    /// The probes after `chain`.
    pub fn through(&self, chain: &RuleChain) -> Self {
        if chain.is_empty() {
            return self.clone();
        }
        Self {
            rows: self
                .rows
                .iter()
                .filter_map(|probe| match apply_rules(probe.clone(), &chain.rules) {
                    Ok(shaped) => shaped,
                    Err(_) => Some(probe.clone()),
                })
                .collect(),
            schema_events: self
                .schema_events
                .iter()
                .filter_map(|probe| apply_rules(probe.clone(), &chain.rules).ok().flatten())
                .collect(),
        }
    }

    /// Split the probes the way the router will split their events: first matching
    /// route, else the default sink.
    pub fn split(self, routes: &[crate::config::pipeline::RouteConfig]) -> (Self, Vec<Self>) {
        let mut default = Self::default();
        let mut per_route = vec![Self::default(); routes.len()];
        let slot = |event: &Event| {
            let key = QualifiedTable {
                schema: event.schema.clone(),
                table: event.table.clone(),
            }
            .display();
            routes
                .iter()
                .position(|route| rustcdc::pipeline::table_matches(&route.table_pattern, &key))
        };
        for event in self.rows {
            match slot(&event) {
                Some(index) => per_route[index].rows.push(event),
                None => default.rows.push(event),
            }
        }
        for event in self.schema_events {
            match slot(&event) {
                Some(index) => per_route[index].schema_events.push(event),
                None => default.schema_events.push(event),
            }
        }
        (default, per_route)
    }

    /// The row tables, deduplicated.
    pub fn row_tables(&self) -> Vec<QualifiedTable> {
        tables_of(&self.rows)
    }

    /// The schema-event tables, deduplicated.
    pub fn schema_event_tables(&self) -> Vec<QualifiedTable> {
        tables_of(&self.schema_events)
    }
}

fn tables_of(events: &[Event]) -> Vec<QualifiedTable> {
    let mut tables: Vec<QualifiedTable> = events
        .iter()
        .map(|event| QualifiedTable {
            schema: event.schema.clone(),
            table: event.table.clone(),
        })
        .collect();
    tables.sort();
    tables.dedup();
    tables
}

/// The schema-change event a connector publishes when it captures DDL for `table`.
fn schema_change_probe(table: &QualifiedTable) -> Event {
    let schema = table.schema.clone().unwrap_or_default();
    CapturedDdl {
        ddl_type: "ALTER_TABLE".to_string(),
        schema: schema.clone(),
        table: table.table.clone(),
        statement: format!("ALTER TABLE {} /* probed at startup */", table.display()),
        result_schema: Some(TableSchema {
            schema,
            table: table.table.clone(),
            columns: vec![ColumnDef {
                name: "id".to_string(),
                data_type: "bigint".to_string(),
                nullable: false,
                constraints: vec!["primary_key".to_string()],
            }],
            primary_keys: vec!["id".to_string()],
            version: 0,
        }),
        schema_diff: None,
        ts: 0,
    }
    .to_event("preflight", String::new(), 0)
}

/// Apply an action that rewrites the event in place of dropping it.
///
/// `unwrap`, `flatten`, `metadata_projection` and `key_shaping` shape rows. A delete or a
/// truncate has no after-image, and creating one would contradict its operation.
fn apply_action(mut event: Event, action: &TransformActionConfig) -> Result<Event> {
    match action {
        TransformActionConfig::Unwrap { field } => reshape(&mut event, field, |_, document, _| {
            // The columns the source could not supply were the old row's.
            Ok((document, Unavailable::Cleared))
        })?,
        TransformActionConfig::Flatten { field, prefix } => {
            let prefix = prefix.as_deref().unwrap_or_default();
            reshape(&mut event, field, |mut row, document, withheld| {
                for (key, value) in document {
                    let column = format!("{prefix}{key}");
                    // The document repeats the column: nothing is lost.
                    if row.get(&column) == Some(&value) {
                        continue;
                    }
                    if row.contains_key(&column) || withheld.contains(&column) {
                        return Err(Error::TransformError(format!(
                            "flatten: '{field}' holds a field that becomes column '{column}', \
                             which the row already has with another value. Set another prefix on the flatten action \
                             so that the two differ"
                        )));
                    }
                    row.insert(column, value);
                }
                Ok((row, Unavailable::Kept))
            })?;
        }
        TransformActionConfig::Route { table, schema } => {
            if let Some(table) = table {
                event.table.clone_from(table);
            }
            if let Some(schema) = schema {
                event.schema = Some(schema.clone());
            }
        }
        TransformActionConfig::MetadataProjection {
            target_field,
            fields,
        } => {
            let metadata = Value::Object(metadata_of(&event, fields));
            insert_after(&mut event, target_field, metadata);
        }
        TransformActionConfig::KeyShaping {
            target_field,
            source,
        } => {
            let key = shaped_key(&event, *source)?;
            insert_after(&mut event, target_field, key);
        }
        // Built once by `compile_action` and dispatched through `CompiledAction`, so
        // they never reach this per-event path.
        TransformActionConfig::Filter { .. }
        | TransformActionConfig::Mask { .. }
        | TransformActionConfig::FieldMapping { .. }
        | TransformActionConfig::Outbox { .. } => {
            return Err(Error::ConfigError(format!(
                "internal: {} is a prebuilt stage and must not be dispatched per event",
                action_label(action)
            )));
        }
    }
    Ok(event)
}

fn action_label(action: &TransformActionConfig) -> &'static str {
    match action {
        TransformActionConfig::Unwrap { .. } => "unwrap",
        TransformActionConfig::Flatten { .. } => "flatten",
        TransformActionConfig::Filter { .. } => "filter",
        TransformActionConfig::Route { .. } => "route",
        TransformActionConfig::MetadataProjection { .. } => "metadata_projection",
        TransformActionConfig::KeyShaping { .. } => "key_shaping",
        TransformActionConfig::Mask { .. } => "mask",
        TransformActionConfig::FieldMapping { .. } => "field_mapping",
        TransformActionConfig::Outbox { .. } => "outbox",
    }
}

enum Unavailable {
    Kept,
    Cleared,
}

/// Rebuild each full row image from the row without `field` and the object `field` held.
///
/// Both images, so that a delete addresses the row an insert created. The before-image is
/// best effort: a key-only one has no document, and an update may have started from none.
/// The after-image of a table row must have it, unless the source reported it unavailable.
fn reshape(
    event: &mut Event,
    field: &str,
    rebuild: impl Fn(
        Map<String, Value>,
        Map<String, Value>,
        &[String],
    ) -> Result<(Map<String, Value>, Unavailable)>,
) -> Result<()> {
    let apply = |row: &mut Map<String, Value>, unavailable: &mut Vec<String>, document| {
        let mut rest = std::mem::take(row);
        rest.remove(field);
        let (rebuilt, availability) = rebuild(rest, document, unavailable.as_slice())?;
        *row = rebuilt;
        if matches!(availability, Unavailable::Cleared) {
            unavailable.clear();
        }
        Ok::<(), Error>(())
    };

    let mut reshaped = false;
    if let Some((Value::Object(row), unavailable)) = event.before.full_parts_mut()
        && let Some(document) = row.get(field).and_then(json_object)
    {
        apply(row, unavailable, document)?;
        reshaped = true;
    }

    if let Some(Value::Object(row)) = event.after.as_mut() {
        if let Some(document) = row.get(field).and_then(json_object) {
            apply(row, &mut event.unavailable_columns, document)?;
            reshaped = true;
        } else if matches!(
            event.op,
            Operation::Insert | Operation::Update | Operation::Read
        ) && !event.unavailable_columns.iter().any(|name| name == field)
        {
            return Err(Error::TransformError(format!(
                "after.{field} is not a JSON object, or text holding one, for table '{}'",
                event.table
            )));
        }
    }

    // The document's fields stand where the table's columns were; whatever names result,
    // the table's shape no longer describes them.
    if reshaped {
        event.shape = None;
    }
    Ok(())
}

fn metadata_of(event: &Event, fields: &[TransformMetadataField]) -> Map<String, Value> {
    let mut metadata = Map::new();

    for field in fields {
        match field {
            TransformMetadataField::SourceName => {
                metadata.insert(
                    "source_name".to_string(),
                    Value::String(event.source.source_name.clone()),
                );
            }
            TransformMetadataField::Offset => {
                metadata.insert(
                    "offset".to_string(),
                    Value::String(event.source.offset.clone()),
                );
            }
            TransformMetadataField::SourceTimestamp => {
                metadata.insert(
                    "source_timestamp".to_string(),
                    Value::Number(event.source.timestamp.into()),
                );
            }
            TransformMetadataField::EventTimestamp => {
                metadata.insert(
                    "event_timestamp".to_string(),
                    Value::Number(event.ts.into()),
                );
            }
            TransformMetadataField::Schema => {
                metadata.insert(
                    "schema".to_string(),
                    event
                        .schema
                        .as_ref()
                        .map_or(Value::Null, |schema| Value::String(schema.clone())),
                );
            }
            TransformMetadataField::Table => {
                metadata.insert("table".to_string(), Value::String(event.table.clone()));
            }
            TransformMetadataField::Operation => {
                metadata.insert(
                    "operation".to_string(),
                    Value::String(event.op.to_str().to_string()),
                );
            }
            TransformMetadataField::PrimaryKey => {
                metadata.insert(
                    "primary_key".to_string(),
                    event.primary_key.as_ref().map_or(Value::Null, |keys| {
                        Value::Array(keys.iter().map(|key| Value::String(key.clone())).collect())
                    }),
                );
            }
        }
    }

    metadata
}

/// The key, `null` for an event without one: a key missing a column would address every row
/// that shares the rest of it.
fn shaped_key(event: &Event, source: TransformKeySource) -> Result<Value> {
    Ok(match source {
        TransformKeySource::PrimaryKey => event.primary_key_values().unwrap_or(Value::Null),
        TransformKeySource::Fingerprint => Value::String(
            fingerprint_event_stable(event)
                .map_err(|e| Error::SerializationError(e.to_string()))?,
        ),
    })
}

fn insert_after(event: &mut Event, field: &str, value: Value) {
    if let Some(Value::Object(row)) = event.after.as_mut() {
        row.insert(field.to_string(), value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    use crate::config::schema::{
        TransformRuntimeConfig, TransformRuntimeMode, WasmTransformConfig,
    };
    use rustcdc::Operation;
    use rustcdc::core::SourceMetadata;
    use serde_json::json;
    use tempfile::TempDir;

    fn table(entry: &str) -> QualifiedTable {
        QualifiedTable::parse_concrete(entry).expect("concrete table")
    }

    fn schema_event_names(probes: &PreflightProbes) -> Vec<String> {
        probes
            .schema_event_tables()
            .iter()
            .map(QualifiedTable::display)
            .collect()
    }

    /// The schema-event table keeps the configured schema half, whatever the connector
    /// calls it: a PostgreSQL or SQL Server schema, or a MySQL database.
    #[test]
    fn schema_event_tables_keep_each_connectors_schema_half() {
        let probes = PreflightProbes::for_tables(&[
            table("inventory.orders"),
            table("dbo.orders"),
            table("orders"),
        ])
        .through_pipeline(&TransformRuntimeConfig::default(), &[]);
        assert_eq!(
            schema_event_names(&probes),
            vec![
                "orders__ddl_events",
                "dbo.orders__ddl_events",
                "inventory.orders__ddl_events"
            ]
        );
    }

    /// A WASM module runs after the native rules and cannot be run at startup. It may drop
    /// schema events, so none are predicted rather than demanding topics it never writes.
    #[test]
    fn schema_event_tables_predicts_nothing_under_a_wasm_runtime() {
        let wasm = TransformRuntimeConfig {
            mode: TransformRuntimeMode::Wasm,
            ..TransformRuntimeConfig::default()
        };
        let probes =
            PreflightProbes::for_tables(&[table("public.orders")]).through_pipeline(&wasm, &[]);
        assert!(probes.schema_event_tables().is_empty());
        assert_eq!(probes.row_tables(), vec![table("public.orders")]);
    }

    /// A filter that keeps one table leaves the others without a topic to demand, and a
    /// route preflights the table under the name it gives.
    #[test]
    fn the_pipelines_rules_narrow_and_rename_the_preflight_tables() {
        let rules: Vec<TransformRuleConfig> = serde_json::from_value(json!([
            {"name": "keep_orders", "actions": [{"type": "filter", "include_tables": ["orders"]}]},
            {"name": "rename", "actions": [{"type": "route", "table": "orders_v2"}]},
        ]))
        .expect("rules");
        let probes =
            PreflightProbes::for_tables(&[table("public.orders"), table("public.customers")])
                .through_pipeline(&TransformRuntimeConfig::default(), &rules);
        assert_eq!(probes.row_tables(), vec![table("public.orders_v2")]);
    }

    /// A row the probe cannot satisfy still reaches the sink at runtime under its table's
    /// name, so an erroring rule keeps the row table. The schema event has no row to unwrap and
    /// passes, so its topic is demanded too.
    #[test]
    fn a_rule_that_errors_on_the_probe_keeps_the_row_table() {
        let rules: Vec<TransformRuleConfig> = serde_json::from_value(json!([
            {"name": "unwrap", "actions": [{"type": "unwrap", "field": "payload"}]},
        ]))
        .expect("rules");
        let probes = PreflightProbes::for_tables(&[table("public.outbox")])
            .through_pipeline(&TransformRuntimeConfig::default(), &rules);
        assert_eq!(probes.row_tables(), vec![table("public.outbox")]);
        assert_eq!(
            schema_event_names(&probes),
            vec!["public.outbox__ddl_events"]
        );
    }

    /// A per-row failure is the row's transform failing, not a misconfiguration: it is what
    /// `runtime.transform_error_policy` decides about.
    #[test]
    fn a_missing_unwrap_field_is_a_transform_error() {
        let rules: Vec<TransformRuleConfig> = serde_json::from_value(json!([
            {"name": "unwrap", "actions": [{"type": "unwrap", "field": "payload"}]},
        ]))
        .expect("rules");
        let error = apply_rules(sample_event(), &rules).expect_err("no payload field");
        assert!(error.is_transform_error(), "{error:?}");
    }

    /// Compile config rules and run one event through them.
    fn apply_rules(event: Event, rules: &[TransformRuleConfig]) -> Result<Option<Event>> {
        let compiled = compile_rules(rules.to_vec())?;
        super::apply_rules(event, &compiled)
    }

    fn sample_event() -> Event {
        Event::builder("users", Operation::Insert)
            .after(json!({
                "id": 42,
                "customer": {
                    "name": "alice",
                    "tier": "gold"
                },
                "region": "eu-west-1"
            }))
            .source(SourceMetadata::new("postgres", "0/16B6A71", 10))
            .ts(11)
            .schema("public")
            .primary_key(["id"])
            .build()
    }

    #[test]
    fn ordered_rules_are_deterministic() {
        let event = sample_event();
        let rules = vec![
            TransformRuleConfig {
                name: "route_a".to_string(),
                when: TransformWhenConfig::default(),
                actions: vec![TransformActionConfig::Route {
                    table: Some("users_a".to_string()),
                    schema: None,
                }],
            },
            TransformRuleConfig {
                name: "route_b".to_string(),
                when: TransformWhenConfig::default(),
                actions: vec![TransformActionConfig::Route {
                    table: Some("users_b".to_string()),
                    schema: None,
                }],
            },
        ];

        let transformed = apply_rules(event, &rules)
            .expect("apply")
            .expect("kept event");
        assert_eq!(transformed.table, "users_b");
    }

    #[test]
    fn filter_can_drop_event() {
        let event = sample_event();
        let rules = vec![TransformRuleConfig {
            name: "drop_non_orders".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Filter {
                include_tables: vec!["orders".to_string()],
                include_schemas: Vec::new(),
                include_ops: Vec::new(),
                exclude_ops: Vec::new(),
            }],
        }];

        assert!(apply_rules(event, &rules).expect("apply").is_none());
    }

    #[test]
    fn filter_exclude_ops_drops_only_the_listed_operations() {
        let rules = vec![TransformRuleConfig {
            name: "skip_truncates".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Filter {
                include_tables: Vec::new(),
                include_schemas: Vec::new(),
                include_ops: Vec::new(),
                exclude_ops: vec!["truncate".to_string()],
            }],
        }];

        let mut truncate = sample_event();
        truncate.op = Operation::Truncate;
        assert!(apply_rules(truncate, &rules).expect("apply").is_none());

        for op in [
            Operation::Insert,
            Operation::Update,
            Operation::Delete,
            Operation::Read,
        ] {
            let mut event = sample_event();
            event.op = op;
            assert!(
                apply_rules(event, &rules).expect("apply").is_some(),
                "{op:?} must pass a filter that excludes only truncate"
            );
        }
    }

    #[test]
    fn unwrap_flatten_projection_and_key_shape_work_together() {
        let event = sample_event();
        let rules = vec![TransformRuleConfig {
            name: "pipeline".to_string(),
            when: TransformWhenConfig {
                tables: vec!["users".to_string()],
                schemas: vec!["public".to_string()],
                ops: vec!["insert".to_string()],
            },
            actions: vec![
                TransformActionConfig::Flatten {
                    field: "customer".to_string(),
                    prefix: Some("customer_".to_string()),
                },
                TransformActionConfig::MetadataProjection {
                    target_field: "_meta".to_string(),
                    fields: vec![
                        TransformMetadataField::SourceName,
                        TransformMetadataField::Operation,
                        TransformMetadataField::Table,
                    ],
                },
                TransformActionConfig::KeyShaping {
                    target_field: "_key".to_string(),
                    source: TransformKeySource::PrimaryKey,
                },
            ],
        }];

        let transformed = apply_rules(event, &rules)
            .expect("apply")
            .expect("kept event");

        let after = transformed.after.expect("after payload");
        let obj = after.as_object().expect("object payload");
        assert_eq!(obj.get("customer_name"), Some(&json!("alice")));
        assert_eq!(obj.get("customer_tier"), Some(&json!("gold")));
        assert_eq!(obj.get("_key"), Some(&json!({"id": 42})));
        assert_eq!(
            obj.get("_meta"),
            Some(&json!({
                "source_name": "postgres",
                "operation": "insert",
                "table": "users"
            }))
        );
    }

    // ─── mask / field_mapping / outbox ───────────────────────────────────────

    fn mask_rule_config(rules: Vec<(&str, MaskRuleConfig)>) -> TransformRuleConfig {
        TransformRuleConfig {
            name: "mask".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Mask {
                rules: rules
                    .into_iter()
                    .map(|(path, rule)| (path.to_string(), rule))
                    .collect(),
                default_rule: MaskRuleConfig::Passthrough,
                warn_on_unmatched: true,
            }],
        }
    }

    #[test]
    fn mask_redacts_and_truncates_by_path() {
        let rules = vec![mask_rule_config(vec![
            (
                "region",
                MaskRuleConfig::Redact {
                    placeholder: "***".to_string(),
                },
            ),
            ("customer.name", MaskRuleConfig::Truncate { keep: 2 }),
        ])];

        let masked = apply_rules(sample_event(), &rules)
            .expect("apply")
            .expect("kept");
        let after = masked.after.expect("after");

        assert_eq!(after.get("region"), Some(&json!("***")));
        assert_eq!(after.pointer("/customer/name"), Some(&json!("al")));
        assert_eq!(
            after.pointer("/customer/tier"),
            Some(&json!("gold")),
            "unlisted fields must pass through untouched"
        );
    }

    /// Hashing must be stable across events, or a downstream join on the masked
    /// column silently stops matching.
    #[test]
    fn unsalted_sha256_is_deterministic() {
        let rules = vec![mask_rule_config(vec![(
            "region",
            MaskRuleConfig::UnsaltedSha256,
        )])];

        let first = apply_rules(sample_event(), &rules)
            .expect("apply")
            .expect("kept");
        let second = apply_rules(sample_event(), &rules)
            .expect("apply")
            .expect("kept");

        let a = first.after.expect("after");
        let b = second.after.expect("after");
        assert_eq!(a.get("region"), b.get("region"));
        assert_ne!(a.get("region"), Some(&json!("eu-west-1")));
    }

    /// A rule whose path does not exist is the dangerous case: the column ships in
    /// clear text and nothing fails. The counter is what makes it visible.
    #[test]
    fn unmatched_mask_rules_are_reported() {
        let rules = vec![mask_rule_config(vec![
            (
                "region",
                MaskRuleConfig::Redact {
                    placeholder: "***".to_string(),
                },
            ),
            // Renamed or mistyped column.
            (
                "e_mail",
                MaskRuleConfig::Redact {
                    placeholder: "***".to_string(),
                },
            ),
        ])];

        let pipeline = TransformPipeline::from_config(Default::default(), rules).expect("compile");
        pipeline.rules.apply(sample_event()).expect("apply");

        let unmatched = pipeline.unmatched_rules();
        assert_eq!(
            unmatched.len(),
            1,
            "only the rule that never matched must be reported: {unmatched:?}"
        );
        assert_eq!(unmatched[0].rule, "e_mail");
        assert_eq!(unmatched[0].kind, "mask");
        assert!(
            unmatched[0].transform.starts_with("mask/"),
            "the operator's own rule name must survive into the report: {}",
            unmatched[0].transform
        );
        // The consequence is what makes the alert actionable — a mask rule that never
        // fired means that column shipped in clear text.
        assert!(
            !unmatched[0].consequence.is_empty(),
            "every unmatched rule must carry its consequence"
        );
        assert_eq!(pipeline.report_unmatched_rules(), 1);
    }

    #[test]
    fn field_mapping_renames_sets_and_removes() {
        let rules = vec![TransformRuleConfig {
            name: "map".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::FieldMapping {
                copy: Vec::new(),
                rename: vec![["region".to_string(), "location".to_string()]],
                set: [("source_system".to_string(), json!("crm"))]
                    .into_iter()
                    .collect(),
                remove: vec!["customer.tier".to_string()],
                strict: true,
            }],
        }];

        let mapped = apply_rules(sample_event(), &rules)
            .expect("apply")
            .expect("kept");
        let after = mapped.after.expect("after");

        assert_eq!(after.get("location"), Some(&json!("eu-west-1")));
        assert_eq!(after.get("region"), None, "rename must move, not copy");
        assert_eq!(after.get("source_system"), Some(&json!("crm")));
        assert_eq!(after.pointer("/customer/tier"), None);
    }

    /// `strict = true` exists so a renamed-away column is an error rather than a
    /// silently absent output field.
    #[test]
    fn strict_field_mapping_rejects_a_missing_source_path() {
        let rules = vec![TransformRuleConfig {
            name: "map".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::FieldMapping {
                copy: Vec::new(),
                rename: vec![["does_not_exist".to_string(), "x".to_string()]],
                set: Default::default(),
                remove: Vec::new(),
                strict: true,
            }],
        }];

        apply_rules(sample_event(), &rules).expect_err("strict mapping must fail");
    }

    #[test]
    fn outbox_unwraps_an_insert_into_its_domain_event() {
        let rules = vec![TransformRuleConfig {
            name: "outbox".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Outbox {
                table: "outbox_events".to_string(),
            }],
        }];

        let event = Event::builder("outbox_events", Operation::Insert)
            .after(json!({
                "aggregate_id": "order-42",
                "event_type": "OrderPlaced",
                "payload": {"order_id": 42, "total": 99.5}
            }))
            .source(SourceMetadata::new("postgres", "0/1", 1))
            .ts(1)
            .schema("public")
            .build();

        let routed = apply_rules(event, &rules).expect("apply").expect("kept");

        assert_eq!(routed.table, "OrderPlaced");
        // The aggregate id travels in the body, where the record key is read from.
        assert_eq!(routed.primary_key, Some(vec!["aggregate_id".to_string()]));
        assert_eq!(
            routed.after.expect("after"),
            json!({"order_id": 42, "total": 99.5, "aggregate_id": "order-42"})
        );
    }

    /// An `UPDATE` against the outbox table is a cleanup job marking a row processed,
    /// not a new domain event; rewriting it would fabricate a duplicate.
    #[test]
    fn outbox_passes_non_insert_operations_through() {
        let rules = vec![TransformRuleConfig {
            name: "outbox".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Outbox {
                table: "outbox_events".to_string(),
            }],
        }];

        let event = Event::builder("outbox_events", Operation::Update)
            .after(json!({"id": 1, "processed_at": 1700000000}))
            .source(SourceMetadata::new("postgres", "0/2", 2))
            .ts(2)
            .schema("public")
            .build();

        let passed = apply_rules(event, &rules).expect("apply").expect("kept");
        assert_eq!(passed.table, "outbox_events");
    }

    /// A document field named like a column would replace the row's own value: here its key.
    #[test]
    fn flatten_refuses_a_document_field_the_row_already_has() {
        let rules = vec![TransformRuleConfig {
            name: "flatten".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Flatten {
                field: "doc".to_string(),
                prefix: None,
            }],
        }];
        let event = Event::builder("orders", Operation::Insert)
            .after(json!({"id": "1", "doc": "{\"id\":\"9\"}"}))
            .source(SourceMetadata::new("postgres", "0/1", 1))
            .ts(1)
            .primary_key(["id"])
            .build();
        let error = apply_rules(event, &rules)
            .expect_err("the key must not be replaced")
            .root_cause()
            .to_string();
        assert!(
            error.contains("'id'") && error.contains("prefix"),
            "{error}"
        );
    }

    #[test]
    fn fingerprint_key_shape_is_stable() {
        let event = sample_event();
        let rules = vec![TransformRuleConfig {
            name: "fp".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::KeyShaping {
                target_field: "_fingerprint".to_string(),
                source: TransformKeySource::Fingerprint,
            }],
        }];

        let first = apply_rules(event.clone(), &rules)
            .expect("apply")
            .expect("kept");
        let second = apply_rules(event, &rules).expect("apply").expect("kept");

        let first_after = first.after.expect("after");
        let second_after = second.after.expect("after");
        assert_eq!(
            first_after.get("_fingerprint"),
            second_after.get("_fingerprint")
        );
    }

    /// A transform that materializes a column supersedes the source's claim that
    /// the column was unavailable; entries for still-absent columns must survive.
    #[test]
    fn finalize_drops_materialized_availability_entries_and_keeps_real_holes() {
        let mut event = sample_event();
        event.unavailable_columns = vec!["_meta".to_string(), "large_toast_doc".to_string()];

        let rules = vec![TransformRuleConfig {
            name: "meta".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::MetadataProjection {
                target_field: "_meta".to_string(),
                fields: vec![TransformMetadataField::SourceName],
            }],
        }];

        let transformed = apply_rules(event, &rules)
            .expect("apply")
            .expect("kept event");
        let finalized = finalize_transformed(transformed).expect("valid envelope");

        assert_eq!(
            finalized.unavailable_columns,
            vec!["large_toast_doc".to_string()],
            "materialized column must leave the list; the genuine TOAST hole must stay"
        );
        assert!(finalized.validate().is_ok());
    }

    /// Unwrap replaces `after` wholesale — stale availability claims about the old
    /// shape must not survive into the new one.
    #[test]
    fn unwrap_clears_stale_availability_claims() {
        let mut event = sample_event();
        event.primary_key = Some(vec!["name".to_string()]);
        event.unavailable_columns = vec!["region".to_string()];

        let rules = vec![TransformRuleConfig {
            name: "unwrap".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![TransformActionConfig::Unwrap {
                field: "customer".to_string(),
            }],
        }];

        let transformed = apply_rules(event, &rules)
            .expect("apply")
            .expect("kept event");
        assert!(transformed.unavailable_columns.is_empty());
        assert!(finalize_transformed(transformed).is_ok());
    }

    /// A (mis-)transform that rewrites the op to TRUNCATE while leaving an
    /// availability list behind produces a contract violation the runtime must
    /// reject rather than ship.
    #[test]
    fn finalize_rejects_envelope_contract_violations() {
        let mut event = sample_event();
        event.op = Operation::Truncate;
        event.before = BeforeImage::Unavailable;
        event.after = None;
        event.primary_key = None;
        event.unavailable_columns = vec!["ghost".to_string()];

        let err = finalize_transformed(event).expect_err("must reject");
        assert!(
            err.to_string().contains("invalid event envelope"),
            "unexpected error: {err}"
        );
    }

    fn wasm_fixture_dir() -> TempDir {
        tempfile::tempdir().expect("tempdir")
    }

    fn write_wasm_module(dir: &TempDir, file_name: &str, wat_source: &str) -> PathBuf {
        let wasm_bytes = wat::parse_str(wat_source).expect("valid wat");
        let path = dir.path().join(file_name);
        std::fs::write(&path, wasm_bytes).expect("write wasm");
        path
    }

    const PASS_THROUGH_WAT: &str = r#"
            (module
              (memory (export "memory") 2 2)
              (global $heap (mut i32) (i32.const 8))
              (func (export "alloc") (param $size i32) (result i32)
                (local $ptr i32)
                global.get $heap
                local.tee $ptr
                local.get $size
                i32.add
                global.set $heap
                local.get $ptr)
              (func (export "dealloc") (param i32) (param i32))
              (func (export "rustcdc_abi_version") (result i32) i32.const 2)
              (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
                i32.const 65536
                local.get $ptr
                local.get $len
                memory.copy

                i32.const 65536
                i64.extend_i32_u
                i64.const 32
                i64.shl
                local.get $len
                i64.extend_i32_u
                i64.or))
            "#;

    #[tokio::test]
    async fn wasm_runtime_can_pass_through_event_json() {
        let dir = wasm_fixture_dir();
        let module_path = write_wasm_module(&dir, "passthrough.wasm", PASS_THROUGH_WAT);

        let runtime_cfg = TransformRuntimeConfig {
            mode: TransformRuntimeMode::Wasm,
            wasm: WasmTransformConfig {
                module_path: Some(module_path),
                max_memory_bytes: 128 * 1024,
                max_event_bytes: 64 * 1024,
                ..WasmTransformConfig::default()
            },
        };

        let pipeline = TransformPipeline::from_config(runtime_cfg, Vec::new()).expect("pipeline");
        let event = sample_event();
        let transformed = pipeline.apply(&event).await.expect("apply").expect("kept");

        assert_eq!(transformed.table, event.table);
        assert_eq!(transformed.after, event.after);
    }

    /// A row whose shape describes `id` and `inner`. Unwrapping or flattening `inner` below
    /// leaves the same two names, so the chain's name comparison keeps the shape; only the
    /// action's own removal drops it.
    fn shaped_nested_event() -> Event {
        let shape = rustcdc::RowShape::new(
            "public",
            "users",
            vec![
                rustcdc::ShapeColumn::new("id", "bigint", false),
                rustcdc::ShapeColumn::new("inner", "jsonb", true),
            ],
            vec!["id".into()],
        )
        .expect("shape");
        Event::builder("users", Operation::Insert)
            .after(json!({"id": 1, "inner": {"id": 7, "inner": 5}}))
            .source(SourceMetadata::new("postgres", "0/1", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .shape(std::sync::Arc::new(shape))
            .build()
    }

    async fn apply_one_action(action: TransformActionConfig, event: Event) -> Event {
        let rules = vec![TransformRuleConfig {
            name: "reshape".to_string(),
            when: TransformWhenConfig::default(),
            actions: vec![action],
        }];
        TransformPipeline::from_config(TransformRuntimeConfig::default(), rules)
            .expect("pipeline")
            .apply(&event)
            .await
            .expect("apply")
            .expect("kept")
            .into_owned()
    }

    /// With nothing to apply the event leaves exactly as it came, shape included.
    #[tokio::test]
    async fn an_empty_pipeline_returns_the_event_unchanged_with_its_shape() {
        let event = shaped_nested_event();
        let out = TransformPipeline::from_config(TransformRuntimeConfig::default(), Vec::new())
            .expect("pipeline")
            .apply(&event)
            .await
            .expect("apply")
            .expect("kept");
        assert!(out.shape.is_some());
        assert_eq!(*out, event);
        assert!(matches!(out, Cow::Borrowed(_)), "nothing to copy it for");
    }

    #[tokio::test]
    async fn an_unwrapped_row_carries_no_shape() {
        let event = apply_one_action(
            TransformActionConfig::Unwrap {
                field: "inner".to_string(),
            },
            shaped_nested_event(),
        )
        .await;
        assert_eq!(event.after, Some(json!({"id": 7, "inner": 5})));
        assert!(event.shape.is_none());
    }

    #[tokio::test]
    async fn a_flattened_row_carries_no_shape() {
        let event = apply_one_action(
            TransformActionConfig::Flatten {
                field: "inner".to_string(),
                prefix: Some("inner_".to_string()),
            },
            shaped_nested_event(),
        )
        .await;
        assert_eq!(
            event.after,
            Some(json!({"id": 1, "inner_id": 7, "inner_inner": 5}))
        );
        assert!(event.shape.is_none());
    }

    #[tokio::test]
    async fn a_wasm_module_s_output_carries_no_shape() {
        let dir = wasm_fixture_dir();
        let module_path = write_wasm_module(&dir, "passthrough.wasm", PASS_THROUGH_WAT);
        let runtime_cfg = TransformRuntimeConfig {
            mode: TransformRuntimeMode::Wasm,
            wasm: WasmTransformConfig {
                module_path: Some(module_path),
                max_memory_bytes: 128 * 1024,
                max_event_bytes: 64 * 1024,
                ..WasmTransformConfig::default()
            },
        };
        let pipeline = TransformPipeline::from_config(runtime_cfg, Vec::new()).expect("pipeline");
        let event = shaped_nested_event();
        let transformed = pipeline.apply(&event).await.expect("apply").expect("kept");
        assert_eq!(
            transformed.after, event.after,
            "the module passed the row through"
        );
        assert!(transformed.shape.is_none());
    }

    #[tokio::test]
    async fn wasm_runtime_can_drop_event_with_zero_length_result() {
        let dir = wasm_fixture_dir();
        let module_path = write_wasm_module(
            &dir,
            "drop.wasm",
            r#"
            (module
              (memory (export "memory") 1 1)
              (global $heap (mut i32) (i32.const 8))
              (func (export "alloc") (param $size i32) (result i32)
                (local $ptr i32)
                global.get $heap
                local.tee $ptr
                local.get $size
                i32.add
                global.set $heap
                local.get $ptr)
              (func (export "dealloc") (param i32) (param i32))
              (func (export "rustcdc_abi_version") (result i32) i32.const 2)
              (func (export "transform") (param i32) (param i32) (result i64)
                i64.const 0))
            "#,
        );

        let runtime_cfg = TransformRuntimeConfig {
            mode: TransformRuntimeMode::Wasm,
            wasm: WasmTransformConfig {
                module_path: Some(module_path),
                ..WasmTransformConfig::default()
            },
        };

        let pipeline = TransformPipeline::from_config(runtime_cfg, Vec::new()).expect("pipeline");
        let arrived = sample_event();
        let dropped = pipeline.apply(&arrived).await.expect("apply");

        assert!(dropped.is_none());
    }

    #[tokio::test]
    async fn wasm_runtime_isolates_each_event_invocation() {
        let dir = wasm_fixture_dir();
        let module_path = write_wasm_module(
            &dir,
            "passthrough-reuse.wasm",
            r#"
            (module
              (memory (export "memory") 2 2)
              (global $heap (mut i32) (i32.const 8))
              (func (export "alloc") (param $size i32) (result i32)
                (local $ptr i32)
                global.get $heap
                local.tee $ptr
                local.get $size
                i32.add
                global.set $heap
                local.get $ptr)
              (func (export "dealloc") (param i32) (param i32))
              (func (export "rustcdc_abi_version") (result i32) i32.const 2)
              (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
                i32.const 65536
                local.get $ptr
                local.get $len
                memory.copy

                i32.const 65536
                i64.extend_i32_u
                i64.const 32
                i64.shl
                local.get $len
                i64.extend_i32_u
                i64.or))
            "#,
        );

        let runtime_cfg = TransformRuntimeConfig {
            mode: TransformRuntimeMode::Wasm,
            wasm: WasmTransformConfig {
                module_path: Some(module_path),
                instance_pool_size: 2,
                max_memory_bytes: 128 * 1024,
                max_event_bytes: 64 * 1024,
                ..WasmTransformConfig::default()
            },
        };

        let pipeline = TransformPipeline::from_config(runtime_cfg, Vec::new()).expect("pipeline");
        for i in 0..50 {
            let mut event = sample_event();
            event.ts += i;
            let transformed = pipeline
                .apply(&event)
                .await
                .expect("apply")
                .expect("kept event");
            assert_eq!(transformed.table, event.table);
            assert_eq!(transformed.after, event.after);
        }
    }

    #[tokio::test]
    async fn wasm_runtime_worker_pool_handles_many_invocations() {
        let dir = wasm_fixture_dir();
        let module_path = write_wasm_module(
            &dir,
            "passthrough-pool.wasm",
            r#"
            (module
              (memory (export "memory") 2 2)
              (global $heap (mut i32) (i32.const 8))
              (func (export "alloc") (param $size i32) (result i32)
                (local $ptr i32)
                global.get $heap
                local.tee $ptr
                local.get $size
                i32.add
                global.set $heap
                local.get $ptr)
              (func (export "dealloc") (param i32) (param i32))
              (func (export "rustcdc_abi_version") (result i32) i32.const 2)
              (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
                i32.const 65536
                local.get $ptr
                local.get $len
                memory.copy

                i32.const 65536
                i64.extend_i32_u
                i64.const 32
                i64.shl
                local.get $len
                i64.extend_i32_u
                i64.or))
            "#,
        );

        let runtime_cfg = TransformRuntimeConfig {
            mode: TransformRuntimeMode::Wasm,
            wasm: WasmTransformConfig {
                module_path: Some(module_path),
                instance_pool_size: 4,
                max_memory_bytes: 128 * 1024,
                max_event_bytes: 64 * 1024,
                ..WasmTransformConfig::default()
            },
        };

        let pipeline = TransformPipeline::from_config(runtime_cfg, Vec::new()).expect("pipeline");
        for i in 0..200 {
            let mut event = sample_event();
            event.ts += i;
            let transformed = pipeline
                .apply(&event)
                .await
                .expect("apply")
                .expect("kept event");
            assert_eq!(transformed.table, event.table);
            assert_eq!(transformed.after, event.after);
        }
    }
}
