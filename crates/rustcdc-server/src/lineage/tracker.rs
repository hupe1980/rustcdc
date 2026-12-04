//! Which source table flowed to which destination, as the delivery path observed it.

use std::collections::BTreeMap;
use std::sync::Arc;

use jiff::Timestamp;
use rustcdc::{RouteTarget, RowShape};
use rustlineage::facets::Catalog;

use super::datasets::{DatasetId, Naming, Output};

/// Distinct flows one process tracks. Each is a few hundred bytes; a pipeline with more
/// source-to-destination pairs than this is refused the excess, and the refusal is counted.
pub(crate) const MAX_FLOWS: usize = 10_000;

/// Where a delivered row came from, taken before the transform chain.
#[derive(Debug, Clone)]
pub(crate) enum Origin {
    /// The captured shape names the table, and its columns are the input's schema.
    Shape(Arc<RowShape>),
    /// A row captured without a shape.
    Table {
        schema: Option<String>,
        table: String,
    },
}

impl Origin {
    pub fn of(event: &rustcdc::Event) -> Self {
        match &event.shape {
            // An `Arc` clone: the rows of one table share their shape.
            Some(shape) if !shape.is_compact() => Self::Shape(Arc::clone(shape)),
            _ => Self::Table {
                schema: event.schema.clone(),
                table: event.table.clone(),
            },
        }
    }

    fn schema(&self) -> Option<&str> {
        match self {
            Self::Shape(shape) => Some(shape.schema()).filter(|s| !s.is_empty()),
            Self::Table { schema, .. } => schema.as_deref(),
        }
    }

    fn table(&self) -> &str {
        match self {
            Self::Shape(shape) => shape.table(),
            Self::Table { table, .. } => table,
        }
    }

    fn shape(&self) -> Option<&Arc<RowShape>> {
        match self {
            Self::Shape(shape) => Some(shape),
            Self::Table { .. } => None,
        }
    }

    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Shape(a), Self::Shape(b)) => Arc::ptr_eq(a, b) || a.id() == b.id(),
            (
                Self::Table { schema, table },
                Self::Table {
                    schema: other_schema,
                    table: other_table,
                },
            ) => schema == other_schema && table == other_table,
            _ => false,
        }
    }
}

/// One delivered row's flow, as recorded after its send succeeded.
#[derive(Debug)]
struct Delivered {
    origin: Origin,
    target: RouteTarget,
    schema: Option<String>,
    table: String,
    shape: Option<Arc<RowShape>>,
    children: super::datasets::ChildOutcomes,
}

/// How many recent flows a new row is compared against before it is recorded again. Rows
/// arrive in runs from one table, so the last few cover nearly every row; a repeat that
/// misses them is merged by the tracker, and a batch is bounded, so the cost of missing is
/// one entry, never growth.
const RECENT: usize = 4;

/// The flows of one batch: distinct in practice, cheap to fill on the delivery path.
#[derive(Debug, Default)]
pub(crate) struct BatchFlows {
    delivered: Vec<Delivered>,
}

impl BatchFlows {
    /// Record a row the router delivered to `target`. `event` is the row as delivered (after
    /// transforms); `shape` the complete shape it was delivered with, if it kept one.
    #[cfg(test)]
    pub fn record(
        &mut self,
        origin: Origin,
        target: RouteTarget,
        event: &rustcdc::Event,
        shape: Option<&Arc<RowShape>>,
    ) {
        self.record_through(origin, target, event, shape, Vec::new());
    }

    /// As [`record`](Self::record), with what each chained fan-out child's own transforms
    /// made of the row.
    pub fn record_through(
        &mut self,
        origin: Origin,
        target: RouteTarget,
        event: &rustcdc::Event,
        shape: Option<&Arc<RowShape>>,
        children: super::datasets::ChildOutcomes,
    ) {
        let repeat = self.delivered.iter().rev().take(RECENT).any(|seen| {
            seen.target == target
                && seen.children == children
                && seen.table == event.table
                && seen.schema.as_deref() == event.schema.as_deref()
                && seen.shape.as_ref().map(|s| s.id()) == shape.map(|s| s.id())
                && seen.origin.same(&origin)
        });
        if !repeat {
            self.delivered.push(Delivered {
                origin,
                target,
                schema: event.schema.clone(),
                table: event.table.clone(),
                shape: shape.cloned(),
                children,
            });
        }
    }

    pub fn is_empty(&self) -> bool {
        self.delivered.is_empty()
    }
}

/// A flow's identity: one source table to one destination, or to none (stdout).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct FlowKey {
    pub input: DatasetId,
    pub output: Option<DatasetId>,
}

/// What can be said about a flow's columns.
#[derive(Debug, Clone)]
pub(crate) enum ColumnClaim {
    /// Every row so far arrived with these columns exactly as captured: the shape it was
    /// delivered with, at a destination that keeps column names.
    Identity(Arc<RowShape>),
    /// A row arrived after a transform renamed, masked or rewrote a column.
    Rewritten,
    /// A row arrived without a shape from the source, so nothing vouches for its columns.
    Unknown,
    /// The destination does not keep the row's columns by name (Iceberg, Snowflake,
    /// Databricks), or is no dataset at all.
    NotByName,
}

impl ColumnClaim {
    fn of(origin: &Origin, delivered: Option<&Arc<RowShape>>, output: Option<&Output>) -> Self {
        if !output.is_some_and(|output| output.carries_columns) {
            return Self::NotByName;
        }
        if origin.shape().and_then(|shape| shape.columns()).is_none() {
            return Self::Unknown;
        }
        identity(origin, delivered).map_or(Self::Rewritten, Self::Identity)
    }

    /// A stable name for the API.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Identity(_) => "identity",
            Self::Rewritten => "rewritten",
            Self::Unknown => "unknown",
            Self::NotByName => "not_by_name",
        }
    }

    pub fn identity(&self) -> Option<&Arc<RowShape>> {
        match self {
            Self::Identity(shape) => Some(shape),
            _ => None,
        }
    }

    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Identity(a), Self::Identity(b)) => a.id() == b.id(),
            _ => self.as_str() == other.as_str(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FlowState {
    pub columns: ColumnClaim,
    pub first_seen: Timestamp,
    pub last_seen: Timestamp,
}

#[derive(Debug, Clone)]
pub(crate) struct OutputInfo {
    pub carries_columns: bool,
    pub catalog: Option<Catalog>,
}

/// Every flow this run has delivered, bounded at [`MAX_FLOWS`].
#[derive(Debug)]
pub(crate) struct Tracker {
    naming: Naming,
    pub inputs: BTreeMap<DatasetId, Option<Arc<RowShape>>>,
    pub outputs: BTreeMap<DatasetId, OutputInfo>,
    pub flows: BTreeMap<FlowKey, FlowState>,
    pub refused: u64,
    /// Bumped by every change a lineage consumer would see.
    pub revision: u64,
    scratch: Vec<Output>,
}

impl Tracker {
    pub fn new(naming: Naming) -> Self {
        Self {
            naming,
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            flows: BTreeMap::new(),
            refused: 0,
            revision: 0,
            scratch: Vec::new(),
        }
    }

    /// Fold a committed batch's flows in. Returns whether anything a consumer would see
    /// changed — a new flow, a new shape — rather than only last-seen times.
    pub fn merge(&mut self, batch: BatchFlows, now: Timestamp) -> bool {
        let before = self.revision;
        for delivered in batch.delivered {
            self.merge_one(delivered, now);
        }
        self.revision != before
    }

    fn merge_one(&mut self, delivered: Delivered, now: Timestamp) {
        let input = self
            .naming
            .input(delivered.origin.schema(), delivered.origin.table());
        let mut outputs = std::mem::take(&mut self.scratch);
        outputs.clear();
        self.naming.outputs(
            delivered.target,
            delivered.schema.as_deref(),
            &delivered.table,
            &delivered.children,
            &mut outputs,
        );
        let destinations: Vec<Option<&Output>> = if outputs.is_empty() {
            vec![None]
        } else {
            outputs.iter().map(Some).collect()
        };

        let mut accepted = false;
        for output in destinations {
            let claim = ColumnClaim::of(&delivered.origin, delivered.shape.as_ref(), output);
            let key = FlowKey {
                input: input.clone(),
                output: output.map(|output| output.id.clone()),
            };
            let full = self.flows.len() >= MAX_FLOWS;
            match self.flows.get_mut(&key) {
                Some(state) => {
                    state.last_seen = now;
                    // A claim that a column is untouched has to hold for every row, not for
                    // the latest one: once broken it stays broken for the run. A new
                    // identity (the table was altered) replaces the old one.
                    let next = match (&state.columns, claim) {
                        (ColumnClaim::Rewritten | ColumnClaim::Unknown, _) => None,
                        (_, claim) => Some(claim),
                    };
                    if let Some(next) = next
                        && !state.columns.same(&next)
                    {
                        state.columns = next;
                        self.revision += 1;
                    }
                    accepted = true;
                }
                None if full => self.refused += 1,
                None => {
                    if let Some(output) = output {
                        self.outputs
                            .entry(output.id.clone())
                            .or_insert_with(|| OutputInfo {
                                carries_columns: output.carries_columns,
                                catalog: output.catalog.clone(),
                            });
                    }
                    self.flows.insert(
                        key,
                        FlowState {
                            columns: claim,
                            first_seen: now,
                            last_seen: now,
                        },
                    );
                    self.revision += 1;
                    accepted = true;
                }
            }
        }

        if accepted {
            let shape = delivered.origin.shape().cloned();
            match self.inputs.get_mut(&input) {
                Some(known) if known.as_ref().map(|s| s.id()) == shape.as_ref().map(|s| s.id()) => {
                }
                Some(known) => {
                    *known = shape;
                    self.revision += 1;
                }
                None => {
                    self.inputs.insert(input, shape);
                }
            }
        }
        self.scratch = outputs;
    }
}

/// The delivered shape, when it is an identity of the captured one: every delivered column
/// is a captured column of the same name and type.
///
/// The shape guard already removes the shape from a row whose transforms renamed or
/// rewrote a column; this check makes the claim independent of that, at the cost of a
/// column comparison per new flow or shape.
fn identity(origin: &Origin, delivered: Option<&Arc<RowShape>>) -> Option<Arc<RowShape>> {
    let delivered = delivered?;
    let captured = origin.shape()?.columns()?;
    let columns = delivered.columns()?;
    columns
        .iter()
        .all(|column| {
            captured
                .iter()
                .any(|c| c.name == column.name && c.data_type == column.data_type)
        })
        .then(|| Arc::clone(delivered))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rustcdc::ShapeColumn;

    pub(crate) fn shape(table: &str, columns: &[&str]) -> Arc<RowShape> {
        Arc::new(
            RowShape::new(
                "public",
                table,
                columns
                    .iter()
                    .map(|name| ShapeColumn::new(*name, "int4", false))
                    .collect(),
                vec![columns[0].to_string()],
            )
            .expect("columns"),
        )
    }

    pub(crate) fn event(table: &str, shape: Option<Arc<RowShape>>) -> rustcdc::Event {
        let mut event = rustcdc::core::Event::builder(table, rustcdc::core::Operation::Insert)
            .after(serde_json::json!({"id": 1}))
            .source(rustcdc::core::SourceMetadata::new("postgres", "0/1", 1))
            .ts(1)
            .schema("public")
            .build();
        event.shape = shape;
        event
    }

    pub(crate) fn naming() -> Naming {
        let config = crate::lineage::test_config(
            "[sink]\ntype = \"kafka\"\nbrokers = \"localhost:9092\"\ntopic = \"${schema}.${table}\"\n\n[lineage]\njob = \"j\"\n",
        );
        Naming::new(&config).expect("naming")
    }

    fn batch(rows: &[(&str, Option<Arc<RowShape>>)]) -> BatchFlows {
        let mut batch = BatchFlows::default();
        for (table, shape) in rows {
            let event = event(table, shape.clone());
            batch.record(
                Origin::of(&event),
                RouteTarget::Default,
                &event,
                shape.as_ref(),
            );
        }
        batch
    }

    #[test]
    fn rows_of_one_table_make_one_flow() {
        let orders = shape("orders", &["id", "total"]);
        let batch = batch(&[
            ("orders", Some(orders.clone())),
            ("orders", Some(orders.clone())),
            ("orders", Some(orders)),
        ]);
        assert_eq!(batch.delivered.len(), 1);
        let mut tracker = Tracker::new(naming());
        assert!(tracker.merge(batch, Timestamp::now()));
        let (key, state) = tracker.flows.iter().next().expect("one flow");
        assert_eq!(key.input.name, "app.public.orders");
        assert_eq!(
            key.output.as_ref().map(|o| o.name.as_str()),
            Some("public.orders")
        );
        assert!(state.columns.identity().is_some());
    }

    #[test]
    fn a_repeat_reports_no_change() {
        let orders = shape("orders", &["id"]);
        let mut tracker = Tracker::new(naming());
        assert!(tracker.merge(batch(&[("orders", Some(orders.clone()))]), Timestamp::now()));
        assert!(!tracker.merge(batch(&[("orders", Some(orders))]), Timestamp::now()));
    }

    #[test]
    fn a_shape_change_replaces_the_flow_entry() {
        let mut tracker = Tracker::new(naming());
        tracker.merge(
            batch(&[("orders", Some(shape("orders", &["id"])))]),
            Timestamp::now(),
        );
        let altered = shape("orders", &["id", "note"]);
        assert!(tracker.merge(
            batch(&[("orders", Some(altered.clone()))]),
            Timestamp::now()
        ));
        assert_eq!(tracker.flows.len(), 1, "one flow, not one per shape");
        let state = tracker.flows.values().next().expect("flow");
        assert_eq!(state.columns.identity().map(|s| s.id()), Some(altered.id()));
        let input = tracker
            .inputs
            .values()
            .next()
            .expect("input")
            .as_ref()
            .expect("shape");
        assert_eq!(input.id(), altered.id());
    }

    #[test]
    fn overflow_is_counted() {
        let mut tracker = Tracker::new(naming());
        let rows: Vec<String> = (0..MAX_FLOWS + 3).map(|i| format!("t{i}")).collect();
        let mut batch = BatchFlows::default();
        for table in &rows {
            let event = event(table, None);
            batch.record(Origin::of(&event), RouteTarget::Default, &event, None);
        }
        tracker.merge(batch, Timestamp::now());
        assert_eq!(tracker.flows.len(), MAX_FLOWS);
        assert_eq!(tracker.refused, 3);
        assert!(tracker.inputs.len() <= MAX_FLOWS);
    }

    #[test]
    fn one_rewritten_row_ends_the_flows_column_identity() {
        let orders = shape("orders", &["id"]);
        let mut tracker = Tracker::new(naming());
        tracker.merge(batch(&[("orders", Some(orders.clone()))]), Timestamp::now());
        // Captured with a shape, delivered without one: a transform rewrote a column.
        let mut rewritten = BatchFlows::default();
        let captured = event("orders", Some(orders.clone()));
        rewritten.record(Origin::of(&captured), RouteTarget::Default, &captured, None);
        assert!(tracker.merge(rewritten, Timestamp::now()));
        tracker.merge(batch(&[("orders", Some(orders))]), Timestamp::now());
        let state = tracker.flows.values().next().expect("flow");
        assert_eq!(
            state.columns.as_str(),
            "rewritten",
            "a later identity does not undo it"
        );
    }

    #[test]
    fn a_shapeless_row_has_no_column_identity() {
        let mut tracker = Tracker::new(naming());
        tracker.merge(batch(&[("orders", None)]), Timestamp::now());
        assert!(
            tracker
                .flows
                .values()
                .all(|state| state.columns.as_str() == "unknown")
        );
    }
}
