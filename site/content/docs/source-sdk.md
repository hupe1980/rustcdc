+++
title = "Writing a source"
description = "Write a custom change data capture source in Rust: the methods rustcdc needs, a complete file source to copy, and the check that proves it resumes safely."
weight = 59
+++

A source is a type that implements `Source` and hands out a `StreamHandle`. The runtime
supplies the rest: checkpoints, reconnects, transforms, delivery and metrics.

## Which methods do I have to write?

Four, for a source that only streams:

| Method | What it owes |
|---|---|
| `Source::source_type` | A stable name. It names the checkpoint, so changing it starts over. |
| `Source::start_stream` | A stream that continues **after** the given offset. `None` means the live end. |
| `StreamHandle::next_events` | The next events in commit order, within `timeout_ms`. Empty means "nothing yet". |
| `StreamHandle::position_offset` | The position after everything `next_events` has returned. |

Override the rest when your system needs it:

| Method | When |
|---|---|
| `Source::connect`, `Source::close` | The source holds a connection. `connect` is called again before every reconnect. |
| `Source::start_snapshot`, `SnapshotHandle` | Existing rows have to be read first. `SnapshotHandle::stream_start` must return the log position the snapshot's view was taken at; without it, changes made during the snapshot are lost. |
| `StreamHandle::confirm_lsn` | The system keeps its log until you confirm it. |
| `StreamHandle::resume_offset_for` | The position to resume from differs from the event's own offset. |

## Which offsets are safe?

Each event's `source.offset` is where a restart continues once that event is acknowledged, in
the same format as `position_offset`. Three rules prevent silent loss:

- Return an error when the offset no longer exists, for example after a log rotation. Never
  start at the live end instead.
- Use `Error::SourceError` for what a reconnect can fix and `Error::Unrecoverable` for what it
  cannot. The runtime retries the first and stops at the second.
- Never report a position ahead of the events you have returned.

Delivery is at least once: a restart repeats events after the last durable checkpoint.

## Complete example

This source follows a JSON Lines file and refuses to continue when the file was replaced.
`verify_source` runs it through the real runtime, with restarts before the first change and with
an unacknowledged batch.

```toml
[dependencies]
rustcdc = "0.30"
async-trait = "0.1"
serde_json = "1"
tokio = { version = "1", features = ["full"] }

[dev-dependencies]
rustcdc = { version = "0.30", features = ["test-harnesses"] }
tempfile = "3"
```

```rust
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use rustcdc::checkpoint::GenericOffset;
use rustcdc::source::{Source, StreamHandle};
use rustcdc::testkit::{SourceHarness, verify_source};
use rustcdc::{Error, Event, Offset, Operation, Result, SourceMetadata};

#[derive(Clone)]
struct JsonLines {
    path: PathBuf,
}

struct JsonLinesStream {
    path: PathBuf,
    /// Bytes read, and the first line, which tells this file from its successor.
    position: (u64, String),
}

fn first_line(path: &PathBuf) -> Result<String> {
    let mut line = String::new();
    BufReader::new(std::fs::File::open(path)?).read_line(&mut line)?;
    Ok(if line.ends_with('\n') { line } else { String::new() })
}

#[async_trait]
impl Source for JsonLines {
    fn source_type(&self) -> &str {
        "json_lines"
    }

    async fn start_stream(&mut self, resume: Option<&dyn Offset>) -> Result<Box<dyn StreamHandle>> {
        let position = match resume {
            Some(offset) => serde_json::from_slice(&offset.encode()?)?,
            None => (std::fs::metadata(&self.path)?.len(), first_line(&self.path)?),
        };
        Ok(Box::new(JsonLinesStream { path: self.path.clone(), position }))
    }
}

#[async_trait]
impl StreamHandle for JsonLinesStream {
    async fn next_events(&mut self, timeout_ms: u64) -> Result<Vec<Event>> {
        let mut file = std::fs::File::open(&self.path)?;
        let current = first_line(&self.path)?;
        let (mut end, first) = self.position.clone();
        if file.metadata()?.len() < end || (!first.is_empty() && first != current) {
            return Err(Error::Unrecoverable(format!(
                "{} was replaced; rows after byte {end} of the old file may be missing",
                self.path.display()
            )));
        }

        file.seek(SeekFrom::Start(end))?;
        let mut reader = BufReader::new(file);
        let mut events = Vec::new();
        let mut line = String::new();
        // A line without its newline is still being written.
        while events.len() < 1_000 && reader.read_line(&mut line)? > 0 && line.ends_with('\n') {
            end += line.len() as u64;
            let offset = serde_json::to_string(&(end, &current))?;
            // Use the commit time when your log records one.
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
            events.push(
                Event::builder("lines", Operation::Insert)
                    .source(SourceMetadata::new("json_lines", offset, 0))
                    .after(serde_json::from_str(&line)?)
                    .primary_key(["id"])
                    .ts(now.map_or(1, |elapsed| elapsed.as_millis() as u64))
                    .build(),
            );
            line.clear();
        }
        // Moved only once nothing below can fail.
        self.position = (end, current);
        if events.is_empty() {
            tokio::time::sleep(Duration::from_millis(timeout_ms.min(50))).await;
        }
        Ok(events)
    }

    fn position_offset(&self) -> Option<Box<dyn Offset>> {
        let position = serde_json::to_vec(&self.position).ok()?;
        Some(Box::new(GenericOffset::new("json_lines", position)))
    }
}

/// What the check needs: a fresh source, a way to write rows, and their names.
struct Harness {
    source: JsonLines,
    rows: usize,
}

#[async_trait]
impl SourceHarness for Harness {
    fn source(&self) -> Box<dyn Source> {
        Box::new(self.source.clone())
    }

    async fn write(&mut self, rows: usize) -> Result<Vec<String>> {
        let mut file = std::fs::File::options().append(true).open(&self.source.path)?;
        let ids = self.rows..self.rows + rows;
        self.rows += rows;
        for id in ids.clone() {
            writeln!(file, "{}", serde_json::json!({ "id": id }))?;
        }
        Ok(ids.map(|id| id.to_string()).collect())
    }

    fn name_of(&self, event: &Event) -> String {
        event.after.as_ref().map_or(String::new(), |row| row["id"].to_string())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let source = JsonLines { path: directory.path().join("log.jsonl") };
    std::fs::File::create(&source.path)?;
    verify_source(&mut Harness { source: source.clone(), rows: 0 }).await?;

    // Your own failure cases come on top: here, a replaced file is refused.
    let mut stream = source.clone().start_stream(None).await?;
    std::fs::write(&source.path, "{\"id\":\"new\"}\n")?;
    let error = stream.next_events(10).await.expect_err("a replaced file");
    assert!(matches!(error, Error::Unrecoverable(_)));
    Ok(())
}
```

## How do I run it?

Pass the source to `CdcRuntime::register_source` before `start`, with
`RuntimeSourceConfig::Disabled` in the configuration. The
[embedding guide](@/docs/embedding.md) shows the poll and acknowledge loop.
