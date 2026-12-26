//! Guards on the assembled `/metrics` body.
//!
//! A sibling of `tests.rs` rather than another block inside it: that file had reached the
//! per-file budget `tests/architecture.rs` enforces, and the budget exists because a file
//! nobody can navigate is where defects hide. The seam is by concern — everything here is
//! about the *document* `/metrics` serves, rather than about any one metric's value.

use std::time::Duration;

use super::tests::sample_config;
use super::{AbuseLimitScope, AdminState, InstanceState};

/// Every metric family in `/metrics` must declare itself exactly once.
///
/// # Why this is not covered by the encoder's own guard
///
/// The exposition is a concatenation of independently-built blocks — the library's runtime
/// renderer, the recoverable-error and sink renderers, the SLO block, the auth block, the
/// audit counter and the snapshot-progress block. `PrometheusTextEncoder` tracks the
/// families it has emitted, but that tracking lives inside a single encoder instance and
/// three of those blocks do not use the encoder at all; they `push_str` their headers
/// directly.
///
/// So the invariant the format actually imposes — Prometheus and OpenMetrics both require
/// exactly one `# HELP`/`# TYPE` per family — had no guard spanning the document. A family
/// added to two blocks would render a scrape that strict parsers reject **whole**, so the
/// symptom is every metric disappearing at once, not one metric going wrong.
///
/// The check is on the real assembled body, via the same function the handler serves, so
/// it cannot pass against a reconstruction that has drifted from what is served.
#[tokio::test]
async fn the_metrics_exposition_declares_each_family_once() {
    let mut cfg = sample_config();
    cfg.lineage = Some(toml::from_str("job = \"j\"").expect("lineage section"));
    let admin = AdminState::new(&cfg).await.expect("admin state");

    // Populate the optional blocks, so families that only appear once something has
    // happened are present in the document under test rather than silently skipped.
    admin.set_state(InstanceState::Running).await;
    admin
        .record_rate_limited_request(AbuseLimitScope::Metrics)
        .await;
    admin.record_shutdown_request_os_signal().await;

    let exposition = admin.metrics_exposition().await;

    let mut help: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    let mut type_: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    for line in exposition.lines() {
        let (table, rest) = match line.strip_prefix("# HELP ") {
            Some(rest) => (&mut help, rest),
            None => match line.strip_prefix("# TYPE ") {
                Some(rest) => (&mut type_, rest),
                None => continue,
            },
        };
        let family = rest.split_whitespace().next().unwrap_or_default();
        *table.entry(family).or_default() += 1;
    }

    assert!(
        !help.is_empty(),
        "the fixture rendered no metrics at all, so this guard would pass vacuously"
    );

    // Keyed by family so a family duplicated in both its HELP and its TYPE line — the
    // usual shape — is reported once rather than twice.
    let mut duplicated: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for (family, count) in help.iter().chain(type_.iter()) {
        if *count > 1 {
            duplicated.insert(format!("{family} ({count}x)"));
        }
    }
    let duplicated: Vec<String> = duplicated.into_iter().collect();
    assert!(
        duplicated.is_empty(),
        "these metric families are declared more than once in one exposition, which makes \
         the scrape malformed: {}",
        duplicated.join(", ")
    );
}

/// The lineage families exist exactly when `[lineage]` does: a zero from a reporter that
/// is not there would read as one that is reporting and has nothing to say.
#[tokio::test]
async fn lineage_families_render_only_when_configured() {
    const FAMILIES: [&str; 3] = [
        "# TYPE rustcdc_lineage_events_total counter",
        "# TYPE rustcdc_lineage_flows gauge",
        "# TYPE rustcdc_lineage_flows_refused_total counter",
    ];
    let off = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    let exposition = off.metrics_exposition().await;
    assert!(!exposition.contains("rustcdc_lineage_"), "{exposition}");

    let mut cfg = sample_config();
    cfg.lineage = Some(toml::from_str("job = \"j\"").expect("lineage section"));
    let on = AdminState::new(&cfg).await.expect("admin state");
    let exposition = on.metrics_exposition().await;
    for family in FAMILIES {
        assert_eq!(exposition.matches(family).count(), 1, "{family}");
    }
    assert!(exposition.contains("rustcdc_lineage_events_total{outcome=\"dropped\"} 0"));
}

/// A stalled pipeline commits nothing, so the age has to grow between batches.
#[tokio::test]
async fn the_checkpoint_age_is_read_at_scrape_time() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    assert!(
        !admin
            .metrics_exposition()
            .await
            .contains("rustcdc_slo_checkpoint_age_seconds"),
        "no checkpoint yet: an age of 0 would read as just checkpointed"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let checkpoint = dir.path().join("checkpoint_postgres.json");
    let written = |seconds_ago: u64| {
        let file = std::fs::File::create(&checkpoint).expect("checkpoint");
        file.set_modified(std::time::SystemTime::now() - Duration::from_secs(seconds_ago))
            .expect("mtime");
    };
    admin.attach_checkpoint_age_source(crate::state::CheckpointAgeSource::LocalFs {
        checkpoint_dir: dir.path().to_path_buf(),
        schema_history_path: dir.path().join("schema_history"),
    });
    for seconds_ago in [10_u64, 1_000] {
        written(seconds_ago);
        let exposition = admin.metrics_exposition().await;
        let age: f64 = exposition
            .lines()
            .find_map(|line| line.strip_prefix("rustcdc_slo_checkpoint_age_seconds "))
            .expect("the age is exposed")
            .parse()
            .expect("a number");
        assert!(
            (age - seconds_ago as f64).abs() < 5.0,
            "{age} for a checkpoint written {seconds_ago} s ago"
        );
    }
}

/// An idle source has nothing to checkpoint; its age is not a reason to call the SLO missed.
#[tokio::test]
async fn an_idle_pipeline_is_not_reported_for_its_checkpoint_age() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    let mut data = admin.data.write().await;
    data.state = InstanceState::Running;
    data.checkpoint_age_seconds = Some(1_000.0);
    for (verdict, reported) in [("idle", false), ("stalled", true)] {
        data.health_verdict = Some(verdict.to_string());
        assert_eq!(
            super::slo_reasons(&data)
                .iter()
                .any(|reason| reason.contains("checkpoint age")),
            reported,
            "{verdict}"
        );
    }
}

/// A Prometheus bucket counts every request at or below its bound, once.
#[tokio::test]
async fn an_admin_request_is_counted_once_in_the_latency_histogram() {
    let admin = AdminState::new(&sample_config())
        .await
        .expect("admin state");
    admin.record_status_probe(Duration::from_micros(200)).await;
    let exposition = admin.metrics_exposition().await;
    let buckets: Vec<&str> = exposition
        .lines()
        .filter(|line| line.contains("latency_seconds_histogram_bucket{"))
        .filter_map(|line| line.rsplit(' ').next())
        .collect();
    assert_eq!(
        buckets,
        ["0", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1"]
    );
}
