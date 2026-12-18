use serde_json::Value;
use std::collections::{HashMap, hash_map::Entry};

#[derive(Clone, Copy)]
pub(super) struct Expected {
    pub op: &'static str,
    pub first: i64,
    pub rows: u64,
    pub passes: u64,
}

impl Expected {
    pub fn snapshot(rows: u64) -> Self {
        Self {
            op: "read",
            first: 1,
            rows,
            passes: 0,
        }
    }

    pub fn count(self) -> usize {
        (self.rows * self.passes.max(1)) as usize
    }
}

pub(super) struct Consumed {
    pub arrivals: HashMap<(i64, i64), (i64, i64)>,
    pub duplicates: usize,
    pub partition_rows: Vec<usize>,
    last_insert: Vec<i64>,
}

fn integer(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_str()?.parse().ok())
}

impl Consumed {
    pub fn new(partitions: usize) -> Self {
        Self {
            arrivals: HashMap::new(),
            duplicates: 0,
            partition_rows: vec![0; partitions],
            last_insert: vec![0; partitions],
        }
    }

    // Only a new identity resets the progress deadline. The update observer starts at
    // earliest and can read the entire preceding insert phase again.
    pub fn observe(
        &mut self,
        expected: Expected,
        partition: usize,
        event: &Value,
        at: i64,
    ) -> Result<bool, &'static str> {
        if event["op"] != expected.op {
            if expected.op == "update" && event["op"] == "insert" {
                return Ok(false);
            }
            return Err("unexpected operation");
        }
        let row = &event["after"];
        let id = integer(&row["id"]).ok_or("missing id")?;
        let n = integer(&row["n"]).ok_or("missing pass")?;
        let written = integer(&row["written_us"]).ok_or("missing timestamp")?;
        if !(expected.first..expected.first + expected.rows as i64).contains(&id) {
            return Err("unexpected id");
        }
        if !(if expected.op == "update" {
            1..=expected.passes as i64
        } else {
            0..=0
        })
        .contains(&n)
        {
            return Err("unexpected pass");
        }
        let snapshot = expected.op == "read";
        if (snapshot && written != 0) || (!snapshot && written <= 0) {
            return Err("invalid timestamp");
        }
        let byte = if snapshot { b's' } else { b'x' };
        if !row["payload"]
            .as_str()
            .is_some_and(|p| p.len() == 200 && p.bytes().all(|b| b == byte))
        {
            return Err("invalid payload");
        }
        let last = self
            .last_insert
            .get_mut(partition)
            .ok_or("unexpected partition")?;
        match self.arrivals.entry((id, n)) {
            Entry::Occupied(slot) => {
                if slot.get().0 != written {
                    return Err("conflicting duplicate");
                }
                self.duplicates += 1;
                Ok(false)
            }
            Entry::Vacant(slot) => {
                if expected.op == "insert" {
                    if id <= *last {
                        return Err("first insert out of partition order");
                    }
                    *last = id;
                }
                slot.insert((written, at));
                self.partition_rows[partition] += 1;
                Ok(true)
            }
        }
    }
}

#[test]
fn first_arrivals_reconcile_per_partition_and_replays_never_reset_progress() {
    let mut c = Consumed::new(2);
    let insert = Expected {
        op: "insert",
        first: 1,
        rows: 3,
        passes: 0,
    };
    let mut event = serde_json::json!({"op":"insert","after":{"id":"3","written_us":"200","n":0,"payload":"x".repeat(200)}});
    assert_eq!(c.observe(insert, 0, &event, 1), Ok(true));
    assert_eq!(c.observe(insert, 0, &event, 2), Ok(false));
    assert_eq!(c.duplicates, 1);
    event["after"]["id"] = 1.into();
    assert!(c.observe(insert, 0, &event, 3).is_err());
    assert_eq!(c.observe(insert, 1, &event, 3), Ok(true));
    assert_eq!(c.partition_rows, [1, 1]);
    for (field, bad) in [
        ("id", 4.into()),
        ("written_us", 0.into()),
        ("n", 1.into()),
        ("payload", "bad".into()),
    ] {
        let mut invalid = event.clone();
        invalid["after"][field] = bad;
        assert!(c.observe(insert, 1, &invalid, 4).is_err());
    }
    let update = Expected {
        op: "update",
        passes: 2,
        ..insert
    };
    assert_eq!(c.observe(update, 1, &event, 5), Ok(false));
    event["op"] = "update".into();
    event["after"]["n"] = 3.into();
    assert!(c.observe(update, 1, &event, 6).is_err());
    assert_eq!(c.arrivals.len(), 2);
}
