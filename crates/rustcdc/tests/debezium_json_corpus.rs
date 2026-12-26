//! The `debezium_json` codec against a golden corpus recorded from Debezium Server 3.6.0.Final.
//!
//! `fixtures/debezium_json/<mode>/` holds the same PostgreSQL statements captured twice, on one
//! publication and two slots: `debezium.jsonl` is Debezium Server's Kafka records (key and value,
//! `schemas.enable=false`), `rustcdc.jsonl` is rustcdc's events. Each rustcdc event, encoded
//! by the codec (and split as the sink splits a key change), must equal the next Debezium
//! record on the same topic: key, `op`, `before`, `after`, `message`, and the `source` fields
//! the codec claims. `fixtures/debezium_json/rig/record.sh` re-records it.
#![cfg(feature = "debezium-json")]

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;

use rustcdc::codec::{Codec, DebeziumJsonCodec, DecimalHandlingMode, split_key_change};
use rustcdc::{Event, Operation};
use serde_json::Value;

struct Record {
    key: Value,
    value: Value,
}

fn corpus(mode: &str) -> (Vec<Event>, HashMap<String, VecDeque<Record>>) {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/debezium_json")
        .join(mode);
    let events = std::fs::read_to_string(dir.join("rustcdc.jsonl"))
        .expect("rustcdc.jsonl")
        .lines()
        .map(|line| Event::from_json(line).expect("a rustcdc event"))
        .collect();
    let mut topics: HashMap<String, VecDeque<Record>> = HashMap::new();
    for line in std::fs::read_to_string(dir.join("debezium.jsonl"))
        .expect("debezium.jsonl")
        .lines()
    {
        let record: Value = serde_json::from_str(line).expect("a Debezium record");
        topics
            .entry(record["topic"].as_str().expect("topic").to_string())
            .or_default()
            .push_back(Record {
                key: record["key"].clone(),
                value: record["value"].clone(),
            });
    }
    (events, topics)
}

fn topic(event: &Event) -> String {
    match event.op {
        Operation::Message => "dbz.message".to_string(),
        _ => format!(
            "dbz.{}.{}",
            event.schema.as_deref().unwrap_or_default(),
            event.table
        ),
    }
}

/// The fields of `source` the codec claims to reproduce. A snapshot row's position and
/// transaction are not claimed, nor are the commit time's sub-millisecond digits.
fn claimed_source(source: &Value, snapshot: bool) -> Value {
    let mut fields = vec!["connector", "db", "schema", "table"];
    if !snapshot {
        fields.extend(["snapshot", "txId", "lsn"]);
    }
    fields
        .into_iter()
        .map(|field| (field.to_string(), source[field].clone()))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

fn assert_record(codec: &DebeziumJsonCodec, event: &Event, expected: Record, what: &str) {
    let output = codec
        .encode(event)
        .unwrap_or_else(|e| panic!("{what}: {e}"));
    let key: Value = output
        .key
        .map(|key| serde_json::from_slice(&key).unwrap())
        .unwrap_or(Value::Null);
    let value: Value = serde_json::from_slice(&output.value).unwrap();
    assert_eq!(key, expected.key, "{what}: key");
    let fields: &[&str] = match event.op {
        Operation::Message => &["op", "message"],
        _ => &["op", "before", "after"],
    };
    for field in fields {
        assert_eq!(
            value[field], expected.value[field],
            "{what}: `{field}`\n  rustcdc:  {}\n  debezium: {}",
            value[field], expected.value[field]
        );
    }
    let snapshot = event.op == Operation::Read;
    assert_eq!(
        claimed_source(&value["source"], snapshot),
        claimed_source(&expected.value["source"], snapshot),
        "{what}: source"
    );
}

fn replay(mode: &str, decimal: DecimalHandlingMode) {
    let codec = DebeziumJsonCodec::new("dbz", "postgres").with_decimal_handling_mode(decimal);
    let (events, mut topics) = corpus(mode);
    assert!(events.len() > 20, "the corpus is not empty");
    let mut next = |event: &Event, what: &str| {
        topics
            .get_mut(&topic(event))
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| panic!("{what}: Debezium has no record left on {}", topic(event)))
    };
    for (index, event) in events.iter().enumerate() {
        let what = format!("{mode} #{index} {} {}", event.op, event.table);
        let parts = match split_key_change(event).expect("a complete row") {
            Some((delete, insert)) => vec![delete, insert],
            None => vec![event.clone()],
        };
        for part in &parts {
            assert_record(&codec, part, next(part, &what), &what);
            if part.op == Operation::Delete {
                let tombstone = next(part, &what);
                assert_eq!(tombstone.value, Value::Null, "{what}: a tombstone follows");
                let key: Value = serde_json::from_slice(
                    &codec.encode(part).unwrap().key.expect("a delete has a key"),
                )
                .unwrap();
                assert_eq!(tombstone.key, key, "{what}: the tombstone's key");
            }
        }
    }
    let left: Vec<_> = topics
        .iter()
        .filter(|(_, records)| !records.is_empty())
        .map(|(topic, records)| format!("{topic}: {}", records.len()))
        .collect();
    assert!(
        left.is_empty(),
        "Debezium records no rustcdc event matched: {left:?}"
    );
}

#[test]
fn every_record_matches_debezium_with_decimals_as_strings() {
    replay("string", DecimalHandlingMode::String);
}

#[test]
fn every_record_matches_debezium_with_decimals_as_doubles() {
    replay("double", DecimalHandlingMode::Double);
}
