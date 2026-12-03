//! The OpenLineage run event for the tracker's current state.
//!
//! Every event is a complete snapshot (`COMPLETE_SNAPSHOT`): all inputs and outputs seen so
//! far, so a consumer that missed one event loses nothing by reading the next.

use std::collections::BTreeMap;

use rustlineage::facets::{
    ColumnLineage, EmissionPattern, ErrorMessage, InputField, JobDocumentation, JobOwnership,
    JobTags, JobType, Owner, ProcessingEngine, Schema, Tag, Transformation,
};
use rustlineage::{Dataset, EventType, Job, RunEvent};
use uuid::Uuid;

use super::tracker::Tracker;
use crate::config::lineage::LineageConfig;

/// The longest failure message sent. A connector error can quote a whole server response.
pub(crate) const MAX_ERROR_MESSAGE_BYTES: usize = 2048;

/// The job, with the facets that describe it rather than one run of it.
pub(crate) fn job(config: &LineageConfig) -> Job {
    let mut job = Job::new(&config.namespace, &config.job).with(JobType {
        job_type: Some("JOB".into()),
        emission_pattern: Some(EmissionPattern {
            event_trigger: "EVENT_BASED".into(),
            event_content_mode: "COMPLETE_SNAPSHOT".into(),
            window_duration: None,
        }),
        ..JobType::streaming("RUSTCDC")
    });
    if let Some(description) = config.description.as_deref().filter(|d| !d.is_empty()) {
        job = job.with(JobDocumentation::new(description));
    }
    if !config.owners.is_empty() {
        job = job.with(JobOwnership {
            owners: config.owners.iter().map(Owner::new).collect(),
        });
    }
    if !config.tags.is_empty() {
        job = job.with(JobTags {
            tags: config
                .tags
                .iter()
                .map(|(key, value)| Tag {
                    source: Some("CONFIG".into()),
                    ..Tag::new(key, value)
                })
                .collect(),
        });
    }
    job
}

pub(crate) fn run_event(
    event_type: EventType,
    run_id: Uuid,
    job: &Job,
    tracker: &Tracker,
    failure: Option<&str>,
) -> RunEvent {
    let mut event = RunEvent::new(event_type, run_id, job.clone());
    event
        .run
        .set_facet(ProcessingEngine::new("rustcdc", env!("CARGO_PKG_VERSION")));
    if let Some(message) = failure {
        event.run.set_facet(ErrorMessage::new(message));
    }

    for (id, shape) in &tracker.inputs {
        let mut dataset = Dataset::new(&id.namespace, &id.name);
        if let Some(columns) = shape.as_ref().and_then(|shape| shape.columns()) {
            dataset.set_facet(Schema::from_fields(
                columns
                    .iter()
                    .map(|c| (c.name.as_str(), c.data_type.as_str())),
            ));
        }
        event.inputs.push(dataset);
    }

    // Per output: its flows, and whether every one of them kept the columns untouched.
    let mut into: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (key, state) in &tracker.flows {
        if let Some(output) = &key.output {
            into.entry(output).or_default().push((&key.input, state));
        }
    }
    for (id, info) in &tracker.outputs {
        let mut dataset = Dataset::new(&id.namespace, &id.name);
        if let Some(catalog) = &info.catalog {
            dataset.set_facet(catalog.clone());
        }
        let flows = into.get(id).map(Vec::as_slice).unwrap_or_default();
        // A column fed by one untouched input and one rewritten input is not an identity
        // of either, so the facet is all or nothing per output.
        let all_identity = info.carries_columns
            && !flows.is_empty()
            && flows
                .iter()
                .all(|(_, state)| state.columns.identity().is_some());
        if all_identity {
            let mut schema: Vec<(&str, &str)> = Vec::new();
            let mut lineage = ColumnLineage::default();
            for (input, state) in flows {
                let columns = state
                    .columns
                    .identity()
                    .and_then(|shape| shape.columns())
                    .unwrap_or_default();
                for column in columns {
                    if !schema.iter().any(|(name, _)| *name == column.name) {
                        schema.push((&column.name, &column.data_type));
                    }
                    lineage
                        .fields
                        .entry(column.name.clone())
                        .or_default()
                        .input_fields
                        .push(
                            InputField::new(&input.namespace, &input.name, &column.name)
                                .transformed(Transformation::direct("IDENTITY")),
                        );
                }
            }
            dataset.set_facet(Schema::from_fields(schema));
            dataset.set_facet(lineage);
        }
        event.outputs.push(dataset);
    }
    event
}

/// `{reason}: {error}`, with credentials removed and at most
/// [`MAX_ERROR_MESSAGE_BYTES`] long. The message leaves the process for a third-party
/// backend, where the log's redaction no longer applies.
pub(crate) fn failure_message(reason: &str, error: &str) -> String {
    const SUFFIX: &str = "…";
    let scrubbed = crate::redaction::redact_free_text(&format!("{reason}: {error}"));
    crate::text::truncate_utf8(&scrubbed, MAX_ERROR_MESSAGE_BYTES - SUFFIX.len(), SUFFIX)
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fail_carries_reason_and_scrubbed_message() {
        let error = format!(
            "source connection to postgres://cdc:hunter2@db:5432/app?password=s3cret failed {}",
            "é".repeat(50 * 1024)
        );
        assert!(error.len() > 100 * 1024);
        let message = failure_message("runtime_poll_error", &error);
        assert!(message.starts_with("runtime_poll_error: source connection to postgres://"));
        assert!(!message.contains("hunter2"), "{message}");
        assert!(!message.contains("s3cret"), "{message}");
        assert!(
            message.len() <= MAX_ERROR_MESSAGE_BYTES,
            "{}",
            message.len()
        );
        assert!(message.ends_with('…'));
    }
}
