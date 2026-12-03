// Reading `GET /lineage` for people: what a flow's column claim means, and whether delivery needs a look.
import type { Lineage, LineageFlow } from "./api";

/** The column claim in a few words, for the flow's row. */
export function columnsLabel(flow: LineageFlow): string {
  switch (flow.column_lineage) {
    case "identity": {
      const n = flow.columns?.length ?? 0;
      return n === 1 ? "1 column untouched" : `${n} columns untouched`;
    }
    case "rewritten":
      return "Rewritten";
    case "unknown":
      return "Columns unknown";
    default:
      return "Table only";
  }
}

/** Why no column is claimed, for the flow's sheet. */
export function columnsExplanation(flow: LineageFlow): string {
  switch (flow.column_lineage) {
    case "identity":
      return "Every row of this flow arrived with these columns exactly as captured: same name, same value.";
    case "rewritten":
      return "A transform renamed, masked or rewrote a column of this flow, so no column is claimed. The table-level lineage still holds.";
    case "unknown":
      return "The source captured rows of this table without their shape, so nothing vouches for the columns. The table-level lineage still holds.";
    default:
      return flow.destination
        ? "This destination does not keep the row's columns by name (an Iceberg or Databricks table holds the change envelope; a Snowpipe maps the record onto its table), so lineage is reported per table."
        : "Standard output is not a dataset; the source is reported as read.";
  }
}

/** Healthy while every event reached the backend; attention once one was lost. */
export function deliveryTone(lineage: Extract<Lineage, { enabled: true }>): "healthy" | "attention" {
  return lineage.delivery.failed + lineage.delivery.dropped + lineage.flows_refused > 0 ? "attention" : "healthy";
}

/** Flows grouped by source table, sources in name order. */
export function bySource(flows: LineageFlow[]): [string, LineageFlow[]][] {
  const groups = new Map<string, LineageFlow[]>();
  for (const flow of flows) {
    const key = `${flow.source.namespace}/${flow.source.name}`;
    groups.set(key, [...(groups.get(key) ?? []), flow]);
  }
  return [...groups.entries()].sort(([a], [b]) => a.localeCompare(b));
}
