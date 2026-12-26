//! [`FileJsonlSink`] — append-only NDJSON file sink with async I/O,
//! in-memory batching, size-based rotation, and configurable fsync cadence.

use std::path::{Path, PathBuf};

use tokio::io::{AsyncWriteExt, BufWriter};

use crate::core::{Error, Event, Result};
use crate::sink::SinkAdapter;

// ─── Constants ────────────────────────────────────────────────────────────────

/// Maximum number of pending lines before an automatic flush is triggered.
const BATCH_MAX_LINES: usize = 128;
/// Maximum number of pending bytes before an automatic flush is triggered.
const BATCH_MAX_BYTES: usize = 256 * 1024; // 256 KiB
/// Internal `BufWriter` capacity.
const WRITE_BUF_CAPACITY: usize = 64 * 1024; // 64 KiB

// ─── FileJsonlSinkConfig ──────────────────────────────────────────────────────

/// Configuration knobs for [`FileJsonlSink`].
///
/// Construct with [`FileJsonlSinkConfig::default`] and override as needed,
/// then pass to [`FileJsonlSink::open_with`].
///
/// ```rust
/// use rustcdc::sink::FileJsonlSinkConfig;
///
/// // 100 MiB rotation, fsync every 50 flushes.
/// let config = FileJsonlSinkConfig {
///     rotate_size_bytes: 100 * 1024 * 1024,
///     fsync_every: 50,
/// };
/// ```
#[derive(Debug, Clone)]
pub struct FileJsonlSinkConfig {
    /// Rotate the active file when it reaches this many bytes.
    ///
    /// Set to `0` (the default) to disable rotation entirely.
    pub rotate_size_bytes: u64,

    /// Call `sync_data()` every *n* [`flush`](SinkAdapter::flush) calls.
    ///
    /// `1` (the default) syncs on every flush — safest, slowest.
    /// Higher values amortise the `sync_data` cost across more events at the
    /// expense of a larger crash-safety window.
    pub fsync_every: u32,
}

impl Default for FileJsonlSinkConfig {
    fn default() -> Self {
        Self {
            rotate_size_bytes: 0,
            fsync_every: 1,
        }
    }
}

// ─── FileJsonlSink ────────────────────────────────────────────────────────────

/// Point-in-time structural evidence for a JSONL destination in a trusted directory.
/// A usable shape cannot establish write access, free space or future path identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonlPathStatus {
    /// An existing regular file.
    Regular,
    /// A new file, possibly beneath missing directories.
    Missing,
    /// No final filename was specified.
    Invalid,
    /// A parent component is not a directory.
    ParentInvalid,
    /// A directory, symbolic link or special file occupies the destination.
    NotRegular,
}

/// Appends CDC events to a file as newline-delimited JSON (NDJSON / JSON Lines).
///
/// Events are queued in an in-memory pending batch and written together when the
/// batch reaches 128 lines or 256 KiB, whichever comes first.  An explicit
/// [`flush`](SinkAdapter::flush) always drains the pending batch regardless of
/// its current size.
///
/// Use one writer per path in a trusted directory. A failed or cancelled flush
/// leaves delivery uncertain. Discard the handle and replay from the durable checkpoint.
/// Duplicates are possible, and so is a line that was cut off: opening the file again ends it,
/// so what follows is whole.
///
/// ## Rotation
///
/// When `rotate_size_bytes > 0` the active file is atomically renamed to a
/// timestamped archive (`<stem>.<timestamp_ms>.<rotation_count>.<ext>`) and a
/// fresh active file is opened before any write that would exceed the threshold.
///
/// ## fsync cadence
///
/// Every `fsync_every`-th flush triggers `sync_data()` on top of the regular
/// page-cache flush.  Use `fsync_every = 1` for maximum crash durability
/// (the default) or a higher value (e.g. `100`) to reduce I/O pressure at the
/// cost of a larger crash-safety window.
///
/// ## Example
///
/// ```rust,no_run
/// use rustcdc::sink::{FileJsonlSink, FileJsonlSinkConfig, SinkAdapter};
/// use rustcdc::{Event, Operation};
///
/// # #[tokio::main]
/// # async fn main() -> rustcdc::core::Result<()> {
/// // Simple: no rotation, fsync every flush.
/// let mut sink = FileJsonlSink::open("/tmp/events.jsonl")?;
/// let event = Event::builder("users", Operation::Insert).build();
/// sink.send(&event).await?;
/// sink.close().await?;
///
/// // Advanced: 100 MiB rotation, fsync every 50 flushes.
/// let config = FileJsonlSinkConfig {
///     rotate_size_bytes: 100 * 1024 * 1024,
///     fsync_every: 50,
/// };
/// let mut sink = FileJsonlSink::open_with("/tmp/events-adv.jsonl", config)?;
/// # Ok(())
/// # }
/// ```
pub struct FileJsonlSink {
    writer: BufWriter<tokio::fs::File>,
    path: PathBuf,
    rotate_size_bytes: u64,
    fsync_every: u32,
    flush_count: u32,
    rotation_count: u64,
    bytes_written: u64,
    events_sent: u64,
    pending_lines: Vec<Vec<u8>>,
    pending_bytes: usize,
    closed: bool,
    interrupted: bool,
}

impl std::fmt::Debug for FileJsonlSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileJsonlSink")
            .field("path", &self.path)
            .field("closed", &self.closed)
            .field("events_sent", &self.events_sent)
            .field("pending_lines", &self.pending_lines.len())
            .field("pending_bytes", &self.pending_bytes)
            .field("bytes_written", &self.bytes_written)
            .field("rotation_count", &self.rotation_count)
            .finish()
    }
}

impl FileJsonlSink {
    /// Inspect local metadata without creating directories, opening the file or
    /// testing write permissions. Parent symlinks are resolved by the filesystem.
    pub fn inspect_path(path: impl AsRef<Path>) -> std::io::Result<JsonlPathStatus> {
        use std::io::ErrorKind;
        let path = path.as_ref();
        // Path::file_name normalizes trailing separators and "/.".
        let Some(name) = path.file_name() else {
            return Ok(JsonlPathStatus::Invalid);
        };
        if !path
            .as_os_str()
            .as_encoded_bytes()
            .ends_with(name.as_encoded_bytes())
        {
            return Ok(JsonlPathStatus::Invalid);
        }
        match std::fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() => Ok(JsonlPathStatus::Regular),
            Ok(_) => Ok(JsonlPathStatus::NotRegular),
            Err(e) if e.kind() == ErrorKind::NotADirectory => Ok(JsonlPathStatus::ParentInvalid),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // ENOENT can also mean a dangling link in a parent component.
                for parent in path
                    .ancestors()
                    .skip(1)
                    .take_while(|p| !p.as_os_str().is_empty())
                {
                    match std::fs::symlink_metadata(parent) {
                        Ok(m) if m.is_dir() => break,
                        Ok(m) if m.is_symlink() && std::fs::metadata(parent)?.is_dir() => break,
                        Ok(_) => return Ok(JsonlPathStatus::ParentInvalid),
                        Err(e) if e.kind() == ErrorKind::NotFound => continue,
                        Err(e) => return Err(e),
                    }
                }
                Ok(JsonlPathStatus::Missing)
            }
            Err(e) => Err(e),
        }
    }

    /// Open (or create and append to) the JSONL file at `path`.
    ///
    /// Uses the default configuration: no rotation, `sync_data` on every flush.
    /// Parent directories are created automatically.
    ///
    /// Use [`open_with`](Self::open_with) to configure rotation or a custom
    /// fsync cadence.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(path, FileJsonlSinkConfig::default())
    }

    /// Open (or create and append to) the JSONL file at `path` with a custom
    /// [`FileJsonlSinkConfig`].
    ///
    /// Parent directories are created automatically.
    pub fn open_with(path: impl AsRef<Path>, config: FileJsonlSinkConfig) -> Result<Self> {
        let path = path.as_ref().to_path_buf();

        let create = match Self::inspect_path(&path).map_err(Error::IoError)? {
            JsonlPathStatus::Regular => false,
            JsonlPathStatus::Missing => true,
            _ => {
                return Err(Error::StateError(
                    "FileJsonlSink requires a regular file path in a directory".into(),
                ));
            }
        };
        let mut std_file = crate::core::durability::create_durably(&path, || {
            if create
                && let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Error::StateError(format!(
                        "FileJsonlSink: could not create parent directory '{}': {e}",
                        parent.display()
                    ))
                })?;
            }
            std::fs::OpenOptions::new()
                .create_new(create)
                .read(true)
                .append(true)
                .open(&path)
                .map_err(|e| {
                    Error::StateError(format!(
                        "FileJsonlSink: could not open '{}': {e}",
                        path.display()
                    ))
                })
        })?;

        crate::core::durability::end_last_line(&mut std_file)?;

        // Seed bytes_written from the existing file size so rotation accounts
        // for content written in a previous process lifetime.
        let bytes_written = std_file.metadata().map_err(Error::IoError)?.len();

        Ok(Self {
            writer: BufWriter::with_capacity(
                WRITE_BUF_CAPACITY,
                tokio::fs::File::from_std(std_file),
            ),
            path,
            rotate_size_bytes: config.rotate_size_bytes,
            fsync_every: config.fsync_every.max(1),
            flush_count: 0,
            rotation_count: 0,
            bytes_written,
            events_sent: 0,
            pending_lines: Vec::new(),
            pending_bytes: 0,
            closed: false,
            interrupted: false,
        })
    }

    // ── Inspectors ─────────────────────────────────────────────────────────────

    /// The path this sink appends to.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Total number of events successfully enqueued via [`send`](SinkAdapter::send).
    ///
    /// The counter is not reset on flush or rotation.
    pub fn events_sent(&self) -> u64 {
        self.events_sent
    }

    /// Number of events pending in the in-memory batch (not yet written to disk).
    pub fn queue_depth(&self) -> usize {
        self.pending_lines.len()
    }

    // ── Internal helpers ───────────────────────────────────────────────────────

    fn closed_err(&self) -> Error {
        Error::StateError(format!(
            "FileJsonlSink('{}') is closed",
            self.path.display()
        ))
    }

    /// Write a pre-formatted line (including the trailing `\n`) to the buffered
    /// writer, rotating the active file first if writing the line would push the
    /// cumulative byte count past the configured size threshold.
    ///
    /// The `bytes_written > 0` guard prevents producing empty rotated files on
    /// the very first write or immediately after a prior rotation.
    async fn write_line(&mut self, line: &[u8]) -> Result<()> {
        if self.rotate_size_bytes > 0
            && self.bytes_written > 0
            && self.bytes_written + line.len() as u64 > self.rotate_size_bytes
        {
            self.rotate().await?;
        }
        self.writer.write_all(line).await.map_err(Error::IoError)?;
        self.bytes_written += line.len() as u64;
        Ok(())
    }

    /// Flush the `BufWriter` to the OS page cache and, every `fsync_every`
    /// flushes, issue a `sync_data()` call for crash-safe durability.
    async fn flush_writer(&mut self, closing: bool) -> Result<()> {
        self.writer.flush().await.map_err(Error::IoError)?;
        self.flush_count = self.flush_count.wrapping_add(1);
        if closing || self.flush_count.is_multiple_of(self.fsync_every) {
            self.writer
                .get_ref()
                .sync_data()
                .await
                .map_err(Error::IoError)?;
        }
        Ok(())
    }

    fn ensure_ready(&self) -> Result<()> {
        if self.interrupted {
            return Err(Error::StateError("JSONL delivery interrupted. Inspect the file and reopen from the durable checkpoint.".into()));
        }
        if self.closed {
            return Err(self.closed_err());
        }
        Ok(())
    }

    async fn flush_pending(&mut self, closing: bool) -> Result<()> {
        self.ensure_ready()?;
        // A dropped future may have written a prefix. A retry must never turn
        // that uncertain batch into a successful checkpoint barrier.
        self.interrupted = true;
        let mut batch = std::mem::take(&mut self.pending_lines);
        for line in batch.drain(..) {
            self.write_line(&line).await?;
        }
        self.flush_writer(closing).await?;
        self.pending_lines = batch;
        self.pending_bytes = 0;
        self.interrupted = false;
        Ok(())
    }

    /// Sync before moving the active file. A crash between rename and reopen
    /// leaves the archive intact and the active path absent.
    async fn rotate(&mut self) -> Result<()> {
        // Flush + sync before rename so the rotated file is fully consistent.
        self.writer.flush().await.map_err(Error::IoError)?;
        self.writer
            .get_ref()
            .sync_data()
            .await
            .map_err(Error::IoError)?;

        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        self.rotate_at(ts).await
    }

    async fn rotate_at(&mut self, ts: u128) -> Result<()> {
        // Counters restart at zero and clocks can repeat. Rename may replace
        // its target, so first claim an unused name under exclusive ownership.
        let rotated = loop {
            self.rotation_count += 1;
            let candidate = rotated_path(&self.path, ts, self.rotation_count);
            match tokio::fs::File::create_new(&candidate).await {
                Ok(_) => break candidate,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(Error::IoError(e)),
            }
        };
        // A failed rename may have an uncertain outcome on remote mounts.
        // Leave the reservation for inspection instead of risking archive deletion.
        tokio::fs::rename(&self.path, &rotated)
            .await
            .map_err(Error::IoError)?;

        let new_file = tokio::fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(&self.path)
            .await
            .map_err(Error::IoError)?;

        // The rename and the new file are both entries of this one directory.
        let active = self.path.clone();
        tokio::task::spawn_blocking(move || {
            crate::core::durability::fsync_parent_directory(&active)
        })
        .await
        .map_err(|e| Error::StateError(format!("JSONL directory sync task failed: {e}")))??;

        self.writer = BufWriter::with_capacity(WRITE_BUF_CAPACITY, new_file);
        self.bytes_written = 0;
        Ok(())
    }
}

// ─── rotated_path ─────────────────────────────────────────────────────────────

fn rotated_path(path: &Path, timestamp_ms: u128, rotation_count: u64) -> PathBuf {
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("events");
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let file_name = match path.extension().and_then(|ext| ext.to_str()) {
        Some(ext) => format!("{stem}.{timestamp_ms}.{rotation_count}.{ext}"),
        None => format!("{stem}.{timestamp_ms}.{rotation_count}"),
    };
    parent.join(file_name)
}

// ─── SinkAdapter ──────────────────────────────────────────────────────────────

impl SinkAdapter for FileJsonlSink {
    fn name(&self) -> &str {
        "file-jsonl"
    }

    /// Current number of events in the in-memory pending batch.
    ///
    /// Used by the runtime for back-pressure observation.  Returns `Some(0)`
    /// when all pending events have been flushed to the OS page cache.
    fn queue_depth(&self) -> Option<usize> {
        Some(self.pending_lines.len())
    }

    async fn send(&mut self, event: &Event) -> Result<()> {
        self.ensure_ready()?;
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        self.pending_bytes += line.len();
        self.pending_lines.push(line);
        self.events_sent += 1;
        if self.pending_lines.len() >= BATCH_MAX_LINES || self.pending_bytes >= BATCH_MAX_BYTES {
            self.flush_pending(false).await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        self.flush_pending(false).await
    }

    async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.flush_pending(true).await?;
        self.closed = true;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn delivery_metrics(&self) -> Option<crate::sink::SinkDeliveryMetrics> {
        Some(crate::sink::SinkDeliveryMetrics {
            events_sent: self.events_sent,
            ..Default::default()
        })
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use crate::core::BeforeImage;
    use std::io::BufRead;

    use tempfile::NamedTempFile;

    use crate::core::{EVENT_ENVELOPE_VERSION, Event, Operation, SourceMetadata};
    use crate::sink::SinkAdapter;

    use super::{FileJsonlSink, FileJsonlSinkConfig};

    fn make_event(table: &str) -> Event {
        Event {
            before: BeforeImage::Unavailable,
            after: Some(serde_json::json!({"id": 1})),
            op: Operation::Insert,
            source: SourceMetadata {
                source_name: "test".into(),
                offset: "0".into(),
                timestamp: 1,
            },
            ts: 1,
            schema: None,
            table: table.into(),
            primary_key: None,
            snapshot: None,
            transaction: None,
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape: None,
            unavailable_columns: Vec::new(),
        }
    }

    fn count_lines(path: &std::path::Path) -> usize {
        let f = std::fs::File::open(path).unwrap();
        std::io::BufReader::new(f).lines().count()
    }

    /// A crash can leave the last line cut off. What is written next is a line of its own.
    #[tokio::test]
    async fn a_line_after_a_torn_one_is_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        std::fs::write(&path, b"{\"complete\":1}\n{\"torn").unwrap();
        for _ in 0..2 {
            let mut sink = FileJsonlSink::open(&path).unwrap();
            sink.send(&make_event("next")).await.unwrap();
            sink.close().await.unwrap();
        }
        let written = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<_> = written.lines().collect();
        assert_eq!(lines.len(), 4, "{written}");
        for line in &lines[2..] {
            serde_json::from_str::<Event>(line).unwrap();
        }
    }

    #[tokio::test]
    async fn repeated_rotation_timestamp_preserves_the_prior_archive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        let prior = dir.path().join("events.42.1.jsonl");
        std::fs::write(&prior, b"prior\n").unwrap();
        let mut sink = FileJsonlSink::open(&path).unwrap();
        sink.send(&make_event("a")).await.unwrap();
        sink.flush().await.unwrap();
        sink.rotate_at(42).await.unwrap();
        sink.send(&make_event("b")).await.unwrap();
        sink.close().await.unwrap();
        assert_eq!(std::fs::read(prior).unwrap(), b"prior\n");
        assert_eq!(count_lines(&dir.path().join("events.42.2.jsonl")), 1);
        assert_eq!(count_lines(&path), 1);
    }

    #[test]
    fn cancelled_flush_cannot_acknowledge_a_batch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt.block_on(async {
            let tmp = NamedTempFile::new().unwrap();
            let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
            sink.send(&make_event("first")).await.unwrap();
            // Keep the only filesystem worker busy until the flush future is dropped.
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let worker = tokio::task::spawn_blocking(move || {
                let _ = wait.recv();
            });
            {
                let mut flush = std::pin::pin!(sink.flush());
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(flush.as_mut().poll(&mut cx).is_pending());
            }
            release.send(()).unwrap();
            worker.await.unwrap();
            assert!(sink.flush().await.is_err());
            assert!(sink.close().await.is_err());
        });
    }

    #[tokio::test]
    async fn failed_rotation_cannot_acknowledge_a_lost_batch_on_retry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        let mut sink = FileJsonlSink::open_with(
            &path,
            FileJsonlSinkConfig {
                rotate_size_bytes: 1,
                fsync_every: 1,
            },
        )
        .unwrap();
        sink.send(&make_event("first")).await.unwrap();
        sink.flush().await.unwrap();
        std::fs::rename(&path, dir.path().join("moved")).unwrap();
        sink.send(&make_event("second")).await.unwrap();
        assert!(sink.flush().await.is_err());
        assert!(
            sink.flush().await.is_err(),
            "retry acknowledged the missing second line"
        );
        assert!(sink.send(&make_event("third")).await.is_err());
        assert!(sink.close().await.is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_special_files_and_leaf_symlinks_before_append() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        std::fs::write(&target, b"existing").unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(FileJsonlSink::open(&link).is_err());
        assert!(FileJsonlSink::open("/dev/null").is_err());
        assert_eq!(std::fs::read(target).unwrap(), b"existing");
    }

    #[tokio::test]
    async fn writes_events_as_json_lines() {
        let tmp = NamedTempFile::new().unwrap();
        let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
        sink.send(&make_event("orders")).await.unwrap();
        sink.send(&make_event("products")).await.unwrap();
        sink.flush().await.unwrap();
        sink.close().await.unwrap();
        assert_eq!(count_lines(tmp.path()), 2);
    }

    #[tokio::test]
    async fn appends_across_opens() {
        let tmp = NamedTempFile::new().unwrap();
        {
            let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
            sink.send(&make_event("orders")).await.unwrap();
            sink.close().await.unwrap();
        }
        {
            let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
            sink.send(&make_event("products")).await.unwrap();
            sink.close().await.unwrap();
        }
        assert_eq!(count_lines(tmp.path()), 2);
    }

    #[tokio::test]
    async fn send_after_close_errors() {
        let tmp = NamedTempFile::new().unwrap();
        let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
        sink.close().await.unwrap();
        assert!(sink.send(&make_event("orders")).await.is_err());
    }

    #[tokio::test]
    async fn flush_after_close_errors() {
        let tmp = NamedTempFile::new().unwrap();
        let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
        sink.close().await.unwrap();
        assert!(sink.flush().await.is_err());
    }

    #[tokio::test]
    async fn events_sent_increments() {
        let tmp = NamedTempFile::new().unwrap();
        let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
        assert_eq!(sink.events_sent(), 0);
        sink.send(&make_event("t1")).await.unwrap();
        sink.send(&make_event("t2")).await.unwrap();
        assert_eq!(sink.events_sent(), 2);
        sink.close().await.unwrap();
    }

    #[test]
    fn name_is_file_jsonl() {
        let tmp = NamedTempFile::new().unwrap();
        let sink = FileJsonlSink::open(tmp.path()).unwrap();
        assert_eq!(sink.name(), "file-jsonl");
    }

    #[test]
    fn path_returns_configured_path() {
        let tmp = NamedTempFile::new().unwrap();
        let sink = FileJsonlSink::open(tmp.path()).unwrap();
        assert_eq!(sink.path(), tmp.path());
    }

    #[tokio::test]
    async fn written_lines_are_valid_json() {
        let tmp = NamedTempFile::new().unwrap();
        let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
        sink.send(&make_event("orders")).await.unwrap();
        sink.close().await.unwrap();
        let content = std::fs::read_to_string(tmp.path()).unwrap();
        for line in content.lines() {
            let _: serde_json::Value =
                serde_json::from_str(line).expect("each line must be valid JSON");
        }
    }

    #[test]
    fn queue_depth_reflects_pending_sends() {
        let tmp = NamedTempFile::new().unwrap();
        let sink = FileJsonlSink::open(tmp.path()).unwrap();
        assert_eq!(sink.queue_depth(), 0);
    }

    #[tokio::test]
    async fn rotation_names_stay_unique_under_rapid_rotations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");

        // rotate_size_bytes = 1 byte triggers a rotation on every write.
        let config = FileJsonlSinkConfig {
            rotate_size_bytes: 1,
            fsync_every: 1,
        };
        let mut sink = FileJsonlSink::open_with(&path, config).unwrap();
        let names = ["t1", "t2", "t3", "t4"];
        for name in names {
            sink.send(&make_event(name)).await.unwrap();
        }
        sink.close().await.unwrap();

        let mut delivered: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| {
                let bytes = std::fs::read(entry.unwrap().path()).unwrap();
                let row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                row["table"].as_str().unwrap().to_owned()
            })
            .collect();
        delivered.sort();
        assert_eq!(delivered, names);
    }

    #[tokio::test]
    async fn double_close_is_idempotent() {
        let tmp = NamedTempFile::new().unwrap();
        let mut sink = FileJsonlSink::open(tmp.path()).unwrap();
        sink.close().await.unwrap();
        sink.close().await.unwrap();
    }

    #[test]
    fn debug_impl_does_not_panic() {
        let tmp = NamedTempFile::new().unwrap();
        let sink = FileJsonlSink::open(tmp.path()).unwrap();
        let _ = format!("{sink:?}");
    }
}
