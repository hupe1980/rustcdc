use std::collections::BTreeMap;
use std::sync::LazyLock;

pub(super) static SETTINGS: LazyLock<Settings> = LazyLock::new(|| {
    let mut settings = Settings::default();
    for (name, value) in std::env::vars_os() {
        let Some(key) = name
            .to_str()
            .and_then(|v| v.strip_prefix("PIPELINE_BENCH_"))
        else {
            continue;
        };
        if !matches!(key, "BINARY" | "SMOKE") {
            settings
                .set(key, value.to_str().unwrap_or_default())
                .unwrap_or_else(|e| panic!("{e}"));
        }
    }
    settings
});

#[derive(Default)]
pub(super) struct Settings(pub BTreeMap<String, u64>);

impl Settings {
    fn set(&mut self, key: &str, raw: &str) -> Result<(), String> {
        let (min, max) = match key {
            "ROWS" | "PER_TXN" => (1, 10_000_000),
            "BULK_ROWS" | "SNAPSHOT_ROWS" => (0, 10_000_000),
            "LONG_PASSES" => (0, 100),
            "LONG_SECONDS" => (0, 45),
            "PARTITIONS" => (1, 64),
            "BATCH_BYTES" => (1, 1_048_576),
            "WINDOW" => (1, 100_000),
            "QUEUE" | "FLUSH_EVENTS" => (1, 1_000),
            "POLL_EVENTS" => (1, 1_000_000),
            "CHECKPOINT_MS" => (0, 3_600_000),
            "STREAM_TXNS" => (0, 1),
            _ => {
                return Err(
                    "unsupported PIPELINE_BENCH_ setting, see the performance guide".into(),
                );
            }
        };
        let value = raw
            .parse::<u64>()
            .ok()
            .filter(|v| (min..=max).contains(v))
            .ok_or_else(|| format!("PIPELINE_BENCH_{key} requires an integer in {min}..={max}"))?;
        self.0.insert(key.to_owned(), value);
        Ok(())
    }

    pub fn get(&self, key: &str, default: u64) -> u64 {
        self.0.get(key).copied().unwrap_or(default)
    }

    pub fn partitions(&self) -> i32 {
        self.get("PARTITIONS", 1) as i32
    }

    pub fn section(&self, fields: &[(&str, &str)]) -> String {
        fields
            .iter()
            .filter_map(|(key, field)| {
                let v = self.0.get(*key)?;
                let scalar = if *key == "STREAM_TXNS" {
                    (*v == 1).to_string()
                } else {
                    v.to_string()
                };
                Some(format!("{field} = {scalar}"))
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub fn runtime(&self, transactional: bool) -> String {
        let mut section = self.section(&[
            ("FLUSH_EVENTS", "sink_flush_interval_events"),
            ("QUEUE", "sink_delivery_queue_capacity"),
        ]);
        // A Kafka transaction must always contain its own checkpoint.
        if !transactional {
            section.push('\n');
            section.push_str(&self.section(&[("CHECKPOINT_MS", "checkpoint_interval_ms")]));
        }
        section
    }

    pub fn command(&self, smoke: bool) -> String {
        let mut command = String::new();
        for (key, value) in &self.0 {
            command.push_str(&format!("PIPELINE_BENCH_{key}={value} "));
        }
        command.push_str("cargo xtask pipeline-bench");
        if smoke {
            command.push_str(" --smoke");
        }
        command
    }
}

#[test]
fn settings_are_bounded_and_do_not_echo_arbitrary_text() {
    let mut s = Settings::default();
    for (key, value) in [
        ("RUNTIME", "sink_flush_interval_events = 100 # CANARY_051"),
        ("POSTGRES", "[admin]"),
        ("ROWS", "0"),
        ("PER_TXN", "0"),
        ("PARTITIONS", "65"),
        ("BATCH_BYTES", "1048577"),
        ("WINDOW", "1\n[admin]"),
        ("STREAM_TXNS", "2"),
    ] {
        assert!(!s.set(key, value).unwrap_err().contains("CANARY_051"));
    }
    assert!(s.0.is_empty());
    s.set("BATCH_BYTES", "262144").unwrap();
    s.set("STREAM_TXNS", "0").unwrap();
    assert_eq!(
        s.section(&[("STREAM_TXNS", "stream_in_progress_transactions")]),
        "stream_in_progress_transactions = false"
    );
    assert_eq!(
        s.command(true),
        "PIPELINE_BENCH_BATCH_BYTES=262144 PIPELINE_BENCH_STREAM_TXNS=0 cargo xtask pipeline-bench --smoke"
    );
}

#[test]
fn checkpoint_experiment_never_defers_transactional_state() {
    let mut s = Settings::default();
    s.set("CHECKPOINT_MS", "500").unwrap();
    s.set("FLUSH_EVENTS", "1000").unwrap();
    assert!(s.set("QUEUE", "1001").is_err());
    assert!(s.runtime(false).contains("checkpoint_interval_ms = 500"));
    assert_eq!(s.runtime(true), "sink_flush_interval_events = 1000");
}
