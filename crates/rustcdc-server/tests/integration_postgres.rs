//! End-to-end capture against a real PostgreSQL server.
//!
//! # Why this exists
//!
//! Until this file, **nothing in this repository tested against a real database**. The
//! pipeline was covered end to end by a scripted in-memory source
//! (`src/commands/delivery_contract_tests.rs`), which is excellent for barrier and fault
//! semantics and proves nothing about a connector. Every database-touching test was
//! env-gated and therefore skipped, so the suite was green with the entire capture path
//! unexercised.
//!
//! That boundary — "rustcdc tests connectors, cdc-server tests the server" — is defensible
//! in principle and indefensible in practice, because the defects that matter are
//! *integration* defects between two independently versioned crates. The PostgreSQL WAL
//! transport is a ~900-line wire client upstream, and this file is the only thing in this
//! repository that runs it. See `the_resume_position_does_not_lose_events` for the
//! property that matters most and why its bound is written the way it is.
//!
//! # Running it
//!
//! ```text
//! RUSTCDC_INTEGRATION=1 cargo test --all-features --test integration_postgres
//! ```
//!
//! Requires a working Docker daemon; the test manages the container itself so the local
//! and CI paths are identical. Without `RUSTCDC_INTEGRATION=1` every test here returns
//! immediately — and `tests/architecture.rs` asserts that CI still sets it, so the suite
//! cannot quietly stop running.

#[path = "../../rustcdc/tests/support/matrix.rs"]
mod matrix;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Container name. Fixed rather than random so a killed run leaves one thing to clean up.
const CONTAINER: &str = "rustcdc-integration-postgres";
const HOST_PORT: u16 = 15499;
const PG_PASSWORD: &str = "cdc_integration_pw";
/// Write-scope bearer token for the fixtures that enable the admin surface.
const ADMIN_TOKEN: &str = "integration-write-token";

fn enabled() -> bool {
    std::env::var("RUSTCDC_INTEGRATION").as_deref() == Ok("1")
}

fn docker(args: &[&str]) -> std::process::Output {
    Command::new("docker")
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("failed to run `docker {}`: {e}", args.join(" ")))
}

/// Run SQL through `psql` inside the container, failing on the first error.
///
/// `-v ON_ERROR_STOP=1` matters: without it psql reports success for a script whose
/// statements all failed, and the test would assert against an empty database.
fn psql(sql: &str) -> String {
    use std::io::Write as _;

    let mut child = Command::new("docker")
        .args([
            "exec",
            "-i",
            CONTAINER,
            "psql",
            "-U",
            "postgres",
            "-d",
            "cdc",
            "-v",
            "ON_ERROR_STOP=1",
            "-tAq",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn psql");

    child
        .stdin
        .as_mut()
        .expect("psql stdin")
        .write_all(sql.as_bytes())
        .expect("write sql");

    let output = child.wait_with_output().expect("psql output");
    assert!(
        output.status.success(),
        "psql failed for:\n{sql}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// Start PostgreSQL with logical decoding enabled and wait for it to accept connections.
///
/// `wal_level=logical` is passed as a server argument rather than baked into an image so
/// the whole fixture is one `docker run` that a developer can copy out of this file.
fn start_postgres() {
    let _ = docker(&["rm", "-f", CONTAINER]);

    let out = docker(&[
        "run",
        "-d",
        "--name",
        CONTAINER,
        "-e",
        &format!("POSTGRES_PASSWORD={PG_PASSWORD}"),
        "-e",
        "POSTGRES_DB=cdc",
        "-p",
        &format!("{HOST_PORT}:5432"),
        &format!("postgres:{}", matrix::full(matrix::Engine::Postgres)),
        "-c",
        "wal_level=logical",
        "-c",
        "max_replication_slots=8",
        "-c",
        "max_wal_senders=8",
    ]);
    assert!(
        out.status.success(),
        "failed to start postgres: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // ── Wait for the *real* server, not the one initdb starts ────────────────
    //
    // During initdb the image runs a temporary server that listens only on the Unix socket, so
    // `pg_isready` without a host can succeed and the socket then disappears. Only the real
    // server listens on TCP. Two successes, because the first can still land before it is ready.
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut consecutive = 0;
    while Instant::now() < deadline {
        let ready = docker(&[
            "exec",
            CONTAINER,
            "pg_isready",
            "-h",
            "127.0.0.1",
            "-p",
            "5432",
            "-U",
            "postgres",
            "-d",
            "cdc",
        ]);
        if ready.status.success() {
            consecutive += 1;
            if consecutive >= 2 {
                return;
            }
        } else {
            consecutive = 0;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    panic!("postgres did not become ready within 90s");
}

fn stop_postgres() {
    let _ = docker(&["rm", "-f", CONTAINER]);
}

/// Schema, publication, and a least-privilege replication role.
///
/// `REPLICA IDENTITY FULL` so `DELETE` events carry a full before-image — otherwise the
/// assertions below could not identify which row was deleted, and neither could a real
/// consumer.
fn provision_schema() {
    psql(
        "CREATE TABLE public.orders (id BIGINT PRIMARY KEY, note TEXT NOT NULL);
         ALTER TABLE public.orders REPLICA IDENTITY FULL;
         CREATE PUBLICATION cdc_pub FOR TABLE public.orders;
         CREATE ROLE cdc_user WITH REPLICATION LOGIN PASSWORD 'cdc_pw';
         GRANT USAGE ON SCHEMA public TO cdc_user;
         GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;",
    );
}

struct Fixture {
    dir: tempfile::TempDir,
    config: PathBuf,
    events: PathBuf,
    /// `Some` when the fixture was built with an admin surface, for `POST /signals`.
    admin_port: Option<u16>,
}

/// Extra TOML appended to the generated config, so a test can opt into the admin
/// surface or an `[incremental_snapshot]` section without a second config template
/// drifting away from the first.
#[derive(Default)]
struct Extras {
    /// Bind an admin server on this port and issue `ADMIN_TOKEN` as the write token.
    admin_port: Option<u16>,
    /// Verbatim TOML appended after the generated sections.
    toml: String,
}

/// A row event, as opposed to a schema-change event from captured DDL.
fn is_row_event(event: &serde_json::Value) -> bool {
    event["op"].as_str() != Some("schema_change")
}

impl Fixture {
    fn new(wal_transport: &str, slot: &str) -> Self {
        Self::with_extras(wal_transport, slot, Extras::default())
    }

    fn with_extras(wal_transport: &str, slot: &str, extras: Extras) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let events = dir.path().join("events.jsonl");
        let state = dir.path().join("state");
        let config = dir.path().join("cdc.toml");

        std::fs::write(
            &config,
            format!(
                r#"api_version = "v1"

[source]
require_primary = false

[source.postgres]
host = "127.0.0.1"
port = {HOST_PORT}
user = "cdc_user"
password = {{ env = "RUSTCDC_IT_PG_PASSWORD" }}
database = "cdc"
replication_slot_name = "{slot}"
publication_name = "cdc_pub"
create_replication_slot_if_missing = true
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 500
wal_transport = "{wal_transport}"
table_include_list = ["public.orders"]
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "file_jsonl"
path = "{events}"

[state]
dir = "{state}"

[runtime]
max_poll_wait_ms = 100

{admin}
{extra}
"#,
                events = events.display(),
                state = state.display(),
                admin = match extras.admin_port {
                    // `notification_log_file` is not optional decoration: the loader
                    // refuses write-capable signalling without a notification sink, so
                    // that an accepted signal always leaves a durable trace.
                    Some(port) => format!(
                        "[admin]\nenabled = true\nbind = \"127.0.0.1:{port}\"\n\
                         write_token = {{ env = \"RUSTCDC_IT_ADMIN_TOKEN\" }}\n\
                         notification_log_file = \"{notifications}\"\n",
                        notifications = dir.path().join("notifications.jsonl").display(),
                    ),
                    None => "[admin]\nenabled = false\n".to_string(),
                },
                extra = extras.toml,
            ),
        )
        .expect("write config");

        Self {
            dir,
            config,
            events,
            admin_port: extras.admin_port,
        }
    }

    fn spawn(&self) -> Child {
        let log = std::fs::File::create(self.dir.path().join("pipeline.log")).expect("log file");
        Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .args(["run", "--config-file"])
            .arg(&self.config)
            .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
            .env("RUSTCDC_IT_ADMIN_TOKEN", ADMIN_TOKEN)
            .stdout(Stdio::null())
            // To a file rather than a pipe: a pipe nobody reads fills its buffer and
            // blocks the pipeline once it has logged 64 KiB, which would turn a
            // diagnostic into a hang. The file is in the fixture's temp dir and is read
            // back only when an assertion is about to fail.
            .stderr(Stdio::from(log))
            .spawn()
            .expect("spawn rustcdc")
    }

    /// The `primary_key` array of every captured **row** event, in order.
    fn primary_keys(&self) -> Vec<Vec<String>> {
        let Ok(body) = std::fs::read_to_string(&self.events) else {
            return Vec::new();
        };
        body.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .expect("each sink line is one JSON event")
            })
            .filter(is_row_event)
            .map(|event| {
                event["primary_key"]
                    .as_array()
                    .map(|columns| {
                        columns
                            .iter()
                            .map(|c| c.as_str().unwrap_or_default().to_string())
                            .collect()
                    })
                    .unwrap_or_default()
            })
            .collect()
    }

    /// The state directory the config points at.
    fn state_path(&self) -> PathBuf {
        self.dir.path().join("state")
    }

    /// Whatever the pipeline logged, for a failure message.
    fn stderr(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("pipeline.log"))
            .unwrap_or_else(|e| format!("<could not read pipeline log: {e}>"))
    }

    /// `POST /signals` with the write token, returning `(status, body)`.
    ///
    /// Goes over a real socket rather than through the in-process router, because the
    /// point of this file is the parts the unit suite cannot reach: the middleware stack,
    /// the token check, and — the thing being tested here — the handler actually reaching
    /// a live `RuntimeControl` instead of the `None` it holds in every unit test.
    fn post_signal(&self, body: serde_json::Value) -> (u16, String) {
        let port = self.admin_port.expect("fixture was built without admin");
        let response = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("signal runtime")
            .block_on(async move {
                reqwest::Client::new()
                    .post(format!("http://127.0.0.1:{port}/signals"))
                    .bearer_auth(ADMIN_TOKEN)
                    .json(&body)
                    .send()
                    .await
            })
            .expect("POST /signals");

        let status = response.status().as_u16();
        let body = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("body runtime")
            .block_on(response.text())
            .unwrap_or_default();
        (status, body)
    }

    /// Block until the admin server answers, so a signal is not raced against startup.
    fn wait_for_admin(&self, within: Duration) {
        let port = self.admin_port.expect("fixture was built without admin");
        let deadline = Instant::now() + within;
        loop {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the admin server did not bind 127.0.0.1:{port} within {within:?}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Every captured **row** event, as `(op, id, note)`.
    ///
    /// Schema-change events are filtered out.
    fn captured(&self) -> Vec<(String, String, String)> {
        let Ok(body) = std::fs::read_to_string(&self.events) else {
            return Vec::new();
        };
        body.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .expect("each sink line is one JSON event")
            })
            .filter(is_row_event)
            .map(|event| {
                let row = event
                    .get("after")
                    .filter(|v| !v.is_null())
                    .or_else(|| event.get("before"))
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                let field = |name: &str| {
                    row.get(name)
                        .map(|v| {
                            v.as_str()
                                .map(str::to_string)
                                .unwrap_or_else(|| v.to_string())
                        })
                        .unwrap_or_default()
                };
                (
                    event["op"].as_str().unwrap_or_default().to_string(),
                    field("id"),
                    field("note"),
                )
            })
            .collect()
    }

    /// Wait until at least `expected` events have been written, or fail with what arrived.
    ///
    /// The panic includes the child's stderr. Without it a pipeline that refused to start —
    /// a config error, a slot conflict, a refused connection — reports only "got 0 events",
    /// which is the same message as a pipeline that started and captured nothing. Those
    /// have completely different causes and the distinction was being thrown away.
    fn wait_for(&self, expected: usize, within: Duration) -> Vec<(String, String, String)> {
        let deadline = Instant::now() + within;
        loop {
            let captured = self.captured();
            if captured.len() >= expected {
                return captured;
            }
            if Instant::now() >= deadline {
                panic!(
                    "expected at least {expected} events within {within:?}, got {}:\n{:#?}\n\n\
                     --- pipeline stderr ---\n{}",
                    captured.len(),
                    captured,
                    self.stderr(),
                );
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// Terminate the child and wait for it, so the replication slot is released.
///
/// PostgreSQL refuses a second `START_REPLICATION` while a walsender still holds the slot,
/// so a test that restarts the pipeline has to actually wait for the first one to exit —
/// not merely signal it.
/// Wait until PostgreSQL has released a slot, after the process holding it exited.
///
/// A walsender's teardown is not synchronous with its client's exit: the slot stays
/// `active` for a short window afterwards, and a `START_REPLICATION` inside that window is
/// refused with *"replication slot is already active"*. The pipeline retries through it —
/// that is what `source_connection_retry` is for — but a test that spawns the successor
/// immediately measures the retry schedule rather than the property it names, and fails
/// when the two do not line up.
fn wait_for_slot_released(slot: &str, within: Duration) {
    let deadline = Instant::now() + within;
    while psql(&format!(
        "SELECT active FROM pg_replication_slots WHERE slot_name = '{slot}';"
    )) == "t"
    {
        assert!(
            Instant::now() < deadline,
            "slot '{slot}' was still held {within:?} after the process holding it exited"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn shutdown(mut child: Child) {
    #[cfg(unix)]
    send_sigterm(child.id() as i32);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(200)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
        }
    }
}

/// `SIGTERM` via `kill(1)` — no libc dependency for one signal.
#[cfg(unix)]
fn send_sigterm(pid: i32) {
    let _ = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status();
}

/// Block until the pipeline's replication slot is ready for the DML that follows.
///
/// This replaces a fixed `sleep(6s)` that stood in for "the stream is established by now".
/// Six seconds is enough on an idle machine and is not enough on a loaded one: when slot
/// creation and `START_REPLICATION` took longer, the DML that followed predated the slot,
/// was never captured, and the test failed with "expected at least 3 events, got 0" —
/// pointing at the pipeline rather than at the fixture.
///
/// # What "ready" means depends on the transport, and getting that wrong is subtle
///
/// Under `streaming_replication` a walsender attaches and holds the slot, so
/// `pg_replication_slots.active` goes true and *stays* true. That is a clean edge to wait
/// for.
///
/// Under `sql_peek` there is no walsender at all: the connector calls
/// `pg_logical_slot_peek_binary_changes` over an ordinary SQL connection, so the slot is
/// active only for the instant of each peek and reads `f` in between. Waiting for `active`
/// there is waiting for a transient — it passes when the poll happens to be sampled
/// mid-peek and times out otherwise, which is a flaky test that blames the pipeline.
///
/// So the precondition is: the slot **exists** (both transports), and additionally is
/// **active** only where something holds it open.
fn wait_for_slot_ready(fixture: &Fixture, slot: &str, wal_transport: &str, within: Duration) {
    let needs_walsender = wal_transport == "streaming_replication";
    let deadline = Instant::now() + within;
    loop {
        let state = psql(&format!(
            "SELECT active FROM pg_replication_slots WHERE slot_name = '{slot}';"
        ));
        let exists = !state.is_empty();
        let ready = if needs_walsender {
            state == "t"
        } else {
            exists
        };
        if ready {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replication slot '{slot}' was not ready within {within:?} (transport \
             {wal_transport}, pg_replication_slots reported {state:?}). Under \
             streaming_replication this means no walsender attached; under sql_peek it \
             means the slot was never created. Either way the DML that follows would be \
             invisible to the pipeline.\n\nWhat the pipeline logged:\n{}",
            fixture.stderr()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn setup() -> bool {
    if !enabled() {
        eprintln!(
            "skipping: set RUSTCDC_INTEGRATION=1 (and have Docker running) to execute the \
             PostgreSQL integration suite"
        );
        return false;
    }
    start_postgres();
    provision_schema();
    true
}

/// Insert, update and delete are captured, in order, with full before-images.
///
/// The baseline: this is the first assertion in this repository that the PostgreSQL
/// connector captures anything at all.
#[test]
fn insert_update_and_delete_are_captured_in_order() {
    if !setup() {
        return;
    }

    for transport in ["streaming_replication", "sql_peek"] {
        let fixture = Fixture::new(transport, &format!("it_basic_{transport}"));
        let child = fixture.spawn();

        // The stream has to be established before the DML, or the changes predate the
        // slot and there is nothing to capture.
        wait_for_slot_ready(
            &fixture,
            &format!("it_basic_{transport}"),
            transport,
            Duration::from_secs(60),
        );

        psql(
            "INSERT INTO public.orders VALUES (1,'one');
             UPDATE public.orders SET note='one-b' WHERE id=1;
             DELETE FROM public.orders WHERE id=1;",
        );

        let captured = fixture.wait_for(3, Duration::from_secs(30));
        shutdown(child);

        let ops: Vec<&str> = captured.iter().map(|(op, _, _)| op.as_str()).collect();
        assert_eq!(
            &ops[..3],
            &["insert", "update", "delete"],
            "[{transport}] operations must arrive in commit order: {captured:#?}"
        );
        assert_eq!(captured[1].2, "one-b", "[{transport}] update after-image");
        assert_eq!(
            captured[2].2, "one-b",
            "[{transport}] REPLICA IDENTITY FULL must give the delete a before-image"
        );

        psql("DELETE FROM public.orders;");
        drop(fixture);
    }

    stop_postgres();
}

/// A restart loses nothing and replays nothing.
///
/// The subtlety is where the resume position comes from. PostgreSQL logical decoding
/// filters at **transaction** granularity: a change's own LSN always precedes its
/// transaction's commit record, so resuming from the last delivered event's LSN — or from
/// `lsn + 1` — replays that whole transaction, even though the stored checkpoint is exactly
/// correct. `StreamHandle::resume_offset_for` gives the position *after* the commit record,
/// which is the only one that replays nothing.
///
/// Both properties are now asserted exactly:
///
/// * **no gaps** — every row committed while the pipeline was down is captured, in commit
///   order. Violating this is data loss.
/// * **no replay** — the event count is exactly the number of rows committed.
#[test]
fn the_resume_position_does_not_lose_events() {
    if !setup() {
        return;
    }

    let fixture = Fixture::new("streaming_replication", "it_resume");
    let first = fixture.spawn();
    wait_for_slot_ready(
        &fixture,
        "it_resume",
        "streaming_replication",
        Duration::from_secs(60),
    );

    psql("INSERT INTO public.orders VALUES (1,'before-restart');");
    fixture.wait_for(1, Duration::from_secs(30));
    shutdown(first);
    wait_for_slot_released("it_resume", Duration::from_secs(30));

    // Committed while nothing is capturing. The slot must retain these.
    psql("INSERT INTO public.orders VALUES (2,'while-down-a'),(3,'while-down-b');");

    let second = fixture.spawn();
    wait_for_slot_ready(
        &fixture,
        "it_resume",
        "streaming_replication",
        Duration::from_secs(60),
    );
    psql("INSERT INTO public.orders VALUES (4,'after-restart');");

    let captured = fixture.wait_for(4, Duration::from_secs(30));
    shutdown(second);

    let notes: Vec<&str> = captured.iter().map(|(_, _, note)| note.as_str()).collect();
    for expected in [
        "before-restart",
        "while-down-a",
        "while-down-b",
        "after-restart",
    ] {
        assert!(
            notes.contains(&expected),
            "row '{expected}' was never captured — a restart lost committed data: {captured:#?}"
        );
    }

    // Order is still commit order for the rows that were queued during the outage.
    let position = |note: &str| notes.iter().position(|n| *n == note).expect("present");
    assert!(
        position("while-down-a") < position("while-down-b")
            && position("while-down-b") < position("after-restart"),
        "commit order was not preserved across the restart: {captured:#?}"
    );

    // **Exact**, not a `<= 6` bound: resuming from the transaction boundary replays
    // nothing at all, and a loose bound here would let a redelivery back in silently.
    assert_eq!(
        captured.len(),
        4,
        "a restart must replay nothing: 4 rows committed, {} events captured: {captured:#?}",
        captured.len()
    );

    psql("DELETE FROM public.orders;");
    drop(fixture);
    stop_postgres();
}

/// The exact upstream reproduction, kept as its own test.
///
/// Start, insert one row, idle, shut down cleanly, restart with **no new writes**. The
/// smallest shape that distinguishes "resumes from the last delivered position" from
/// "resumes from the next one", kept separate from the resume test above so a failure says
/// which property broke.
#[test]
fn a_clean_restart_redelivers_nothing() {
    if !setup() {
        return;
    }

    let fixture = Fixture::new("streaming_replication", "it_no_replay");
    let first = fixture.spawn();
    wait_for_slot_ready(
        &fixture,
        "it_no_replay",
        "streaming_replication",
        Duration::from_secs(60),
    );

    psql("INSERT INTO public.orders VALUES (1,'only-row');");
    let after_first = fixture.wait_for(1, Duration::from_secs(30));
    assert_eq!(after_first.len(), 1);

    // Idle before the shutdown, so a redelivery cannot be blamed on a checkpoint that had
    // not yet been written.
    std::thread::sleep(Duration::from_secs(4));
    shutdown(first);
    wait_for_slot_released("it_no_replay", Duration::from_secs(30));

    let second = fixture.spawn();
    // Wait for the slot to be *active* before the settle window, not just for time to
    // pass. This assertion is about an absence — no redelivery — and an absence is
    // trivially satisfied by a pipeline that never started. Without this the test would
    // pass just as happily against a binary that refused to connect.
    wait_for_slot_ready(
        &fixture,
        "it_no_replay",
        "streaming_replication",
        Duration::from_secs(60),
    );
    std::thread::sleep(Duration::from_secs(12));
    shutdown(second);

    let after_restart = fixture.captured();
    assert_eq!(
        after_restart.len(),
        1,
        "a clean restart with no new writes replayed {} extra event(s): {after_restart:#?}",
        after_restart.len() - 1
    );

    psql("DELETE FROM public.orders;");
    drop(fixture);
    stop_postgres();
}

/// A TLS-configured connector must refuse a server without TLS rather than downgrade.
///
/// `TransportConfig::Tls` is enforcing, where `tokio-postgres` defaults to
/// `sslmode=prefer` and silently falls back to an unencrypted connection. This
/// container runs with `ssl = off`, so a TLS transport must fail to connect. Nothing else
/// in this repository exercises that: it is a negative property, and the only way to check
/// it is against a server that really does refuse TLS.
#[test]
fn a_tls_transport_refuses_a_server_without_tls() {
    if !setup() {
        return;
    }

    let fixture = Fixture::new("streaming_replication", "it_tls");
    let tls_config = std::fs::read_to_string(&fixture.config)
        .expect("read config")
        .replace("mode = \"plaintext\"", "mode = \"tls\"");
    std::fs::write(&fixture.config, tls_config).expect("write tls config");

    let mut child = fixture.spawn();
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => break status,
            None if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(250)),
            None => {
                shutdown(child);
                panic!(
                    "a TLS-configured connector kept running against a server with ssl=off; \
                     it must fail rather than silently downgrade to plaintext"
                );
            }
        }
    };

    assert!(
        !status.success(),
        "the process exited cleanly against a server that cannot do TLS"
    );

    drop(fixture);
    stop_postgres();
}

/// `POST /signals` with `execute_snapshot` really backfills, through a live runtime.
///
/// # Why this test is the one that matters for `execute_snapshot`
///
/// The unit suite drives `POST /signals` through the real router, but it cannot give the
/// handler a `RuntimeControl` — the type is not constructible outside a live runtime. So
/// every unit assertion about `execute_snapshot` stops at "the signal was accepted and the
/// audit trail recorded it", and the lifecycle ones had to be rewritten against the
/// *aborted* path once the stub bridge was deleted. Nothing checked that the signal
/// reaches the snapshot driver and that rows come out. This does.
///
/// # What makes the assertion sound
///
/// The rows are committed **before** the pipeline starts, so they sit behind the
/// replication slot's creation point and the live stream can never deliver them. A row
/// that reaches the sink therefore came from the snapshot and nowhere else.
#[test]
fn an_on_demand_snapshot_backfills_rows_the_stream_could_never_deliver() {
    if !setup() {
        return;
    }

    // Committed before anything is streaming: unreachable except by snapshot.
    psql(
        "INSERT INTO public.orders VALUES
           (901,'backfill-a'),
           (902,'backfill-b');",
    );

    let fixture = Fixture::with_extras(
        "streaming_replication",
        "it_snapshot",
        Extras {
            admin_port: Some(18499),
            toml: "\n[incremental_snapshot]\ntables = []\nchunk_size = 2\n".to_string(),
        },
    );

    let child = fixture.spawn();
    fixture.wait_for_admin(Duration::from_secs(60));
    // The slot has to be streaming before the signal, or the snapshot's watermarks have
    // no stream to bracket.
    wait_for_slot_ready(
        &fixture,
        "it_snapshot",
        "streaming_replication",
        Duration::from_secs(60),
    );

    let (status, body) = fixture.post_signal(serde_json::json!({
        "action_type": "execute_snapshot",
        "tables": ["public.orders"],
    }));
    assert!(
        (200..300).contains(&status),
        "POST /signals must be accepted, got {status}: {body}"
    );

    let captured = fixture.wait_for(2, Duration::from_secs(60));
    shutdown(child);

    let mut notes: Vec<String> = captured.iter().map(|(_, _, note)| note.clone()).collect();
    notes.sort();
    assert_eq!(
        notes,
        vec!["backfill-a".to_string(), "backfill-b".to_string()],
        "the on-demand snapshot must deliver the pre-existing rows: {captured:#?}"
    );

    drop(fixture);
    stop_postgres();
}

/// Pause, resume and stop reach the running snapshot, and each ends in the state the API
/// promised. A stopped snapshot ends `STOPPED` and leaves the rest of the table unread.
#[test]
fn snapshot_controls_act_on_the_running_snapshot_and_settle_in_their_own_state() {
    const ROWS: usize = 200_000;
    if !setup() {
        return;
    }
    psql(&format!(
        "INSERT INTO public.orders SELECT i, 'row' FROM generate_series(1000, {}) i;",
        999 + ROWS
    ));
    let fixture = Fixture::with_extras(
        "streaming_replication",
        "it_snapshot_controls",
        Extras {
            admin_port: Some(18502),
            toml: "\n[incremental_snapshot]\ntables = []\nchunk_size = 50\n".to_string(),
        },
    );
    let child = fixture.spawn();
    fixture.wait_for_admin(Duration::from_secs(60));
    wait_for_slot_ready(
        &fixture,
        "it_snapshot_controls",
        "streaming_replication",
        Duration::from_secs(60),
    );
    let settle = |action: &str, expected: &str| {
        let (status, body) = fixture.post_signal(serde_json::json!({
            "signal_id": action,
            "action_type": action,
            "tables": (action == "execute_snapshot").then_some(["public.orders"]),
        }));
        assert!((200..300).contains(&status), "{action}: {status} {body}");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let log = std::fs::read_to_string(fixture.dir.path().join("notifications.jsonl"))
                .unwrap_or_default();
            let states: Vec<String> = log
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|entry| entry["signal_id"] == action)
                .map(|entry| entry["state"].as_str().unwrap_or_default().to_string())
                .collect();
            if states.iter().any(|state| state == expected) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{action} never reached {expected}: {states:#?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    settle("execute_snapshot", "IN_PROGRESS");
    fixture.wait_for(1, Duration::from_secs(60));
    settle("pause_snapshot", "PAUSED");
    std::thread::sleep(Duration::from_secs(1));
    let paused_at = fixture.captured().len();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        fixture.captured().len(),
        paused_at,
        "a paused snapshot reads nothing"
    );
    settle("resume_snapshot", "RESUMED");
    fixture.wait_for(paused_at + 1, Duration::from_secs(60));
    settle("stop_snapshot", "STOPPED");
    std::thread::sleep(Duration::from_secs(1));
    let stopped_at = fixture.captured().len();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        fixture.captured().len(),
        stopped_at,
        "a stopped snapshot reads nothing"
    );
    assert!(
        stopped_at < ROWS,
        "the snapshot was over before it was stopped"
    );
    shutdown(child);

    drop(fixture);
    stop_postgres();
}

/// A configured `table_conditions` filter also scopes an **on-demand** backfill.
///
/// This is the property that lets `validate` accept a condition for a table absent from
/// `incremental_snapshot.tables`: pre-declaring one is how an operator scopes a backfill
/// they will request later. If the on-demand path resolved tables without the configured
/// conditions, that configuration would silently read the whole table — and would disagree
/// with the startup path, so the rows delivered would match no single predicate.
///
/// # What makes the assertion sound
///
/// All three rows are committed before the pipeline starts, behind the slot's creation
/// point, so the live stream can never deliver them and `tables = []` means nothing is
/// backfilled until the signal arrives. Row 900 is excluded by the filter. The wait settles
/// before counting, so an excluded row arriving late fails rather than being raced past.
#[test]
fn an_on_demand_backfill_applies_the_configured_row_filter() {
    if !setup() {
        return;
    }

    psql(
        "INSERT INTO public.orders VALUES
           (900,'excluded-by-filter'),
           (901,'backfill-a'),
           (902,'backfill-b');",
    );

    let fixture = Fixture::with_extras(
        "streaming_replication",
        "it_snapshot_ondemand_filter",
        Extras {
            admin_port: Some(18501),
            toml: r#"
[incremental_snapshot]
tables = []
chunk_size = 2

[incremental_snapshot.table_conditions]
"public.orders" = "t.id >= 901"
"#
            .to_string(),
        },
    );

    let child = fixture.spawn();
    fixture.wait_for_admin(Duration::from_secs(60));
    wait_for_slot_ready(
        &fixture,
        "it_snapshot_ondemand_filter",
        "streaming_replication",
        Duration::from_secs(60),
    );

    let (status, body) = fixture.post_signal(serde_json::json!({
        "action_type": "execute_snapshot",
        "tables": ["public.orders"],
    }));
    assert!(
        (200..300).contains(&status),
        "POST /signals must be accepted, got {status}: {body}"
    );

    fixture.wait_for(2, Duration::from_secs(60));
    // Settle, so an excluded row arriving late is caught rather than raced past.
    std::thread::sleep(Duration::from_secs(3));
    let captured = fixture.captured();
    shutdown(child);

    let mut notes: Vec<String> = captured.iter().map(|(_, _, note)| note.clone()).collect();
    notes.sort();
    assert_eq!(
        notes,
        vec!["backfill-a".to_string(), "backfill-b".to_string()],
        "the on-demand backfill must honour the configured filter: {captured:#?}"
    );

    drop(fixture);
    stop_postgres();
}

/// `SIGTERM` stops the process promptly and releases the owner lease.
///
/// # Why this needs a real process
///
/// Signal delivery is a property of the running binary, and the defect it guards was
/// invisible to every in-process test: the event loop awaited a *freshly constructed*
/// `signal::unix::signal(..)` inside its `select!`, so the registration was torn down and
/// rebuilt on every iteration and a SIGTERM arriving in that window was dropped. The
/// process then ignored `kill` entirely — systemd and Kubernetes wait out the grace period
/// and send SIGKILL, which skips the checkpoint flush and leaves the owner lease held, so
/// the replacement refuses to start until the lease TTL expires.
///
/// The admin server is **enabled**, because that is the shape the defect appeared in and
/// the shape the published image runs.
///
/// # What makes the assertion sound
///
/// Ten seconds is far longer than a clean stop needs and far shorter than the 60s lease
/// TTL, so the lease being gone is evidence of release rather than expiry. A row is
/// committed first so the loop is doing work rather than parked, which is the state the
/// old code only handled by luck.
#[test]
fn sigterm_stops_the_process_and_releases_the_owner_lease() {
    if !setup() {
        return;
    }

    let fixture = Fixture::with_extras(
        "streaming_replication",
        "it_sigterm",
        Extras {
            admin_port: Some(18503),
            toml: String::new(),
        },
    );

    let mut child = fixture.spawn();
    fixture.wait_for_admin(Duration::from_secs(60));
    wait_for_slot_ready(
        &fixture,
        "it_sigterm",
        "streaming_replication",
        Duration::from_secs(60),
    );
    psql("INSERT INTO public.orders VALUES (500,'before-sigterm');");
    fixture.wait_for(1, Duration::from_secs(30));

    let lease = fixture.state_path().join("owner_lease.json");
    assert!(
        lease.exists(),
        "the pipeline must hold an owner lease while it is running"
    );

    #[cfg(unix)]
    send_sigterm(child.id() as i32);
    let deadline = Instant::now() + Duration::from_secs(10);
    let exited = loop {
        match child.try_wait() {
            Ok(Some(_)) => break true,
            _ if Instant::now() >= deadline => break false,
            _ => std::thread::sleep(Duration::from_millis(100)),
        }
    };
    if !exited {
        let _ = child.kill();
        let _ = child.wait();
    }
    assert!(
        exited,
        "the process must stop on SIGTERM within 10s. It did not, so a real deployment \
         would be SIGKILLed after its grace period — losing the checkpoint flush and the \
         lease release.\n\nWhat the pipeline logged:\n{}",
        fixture.stderr()
    );
    assert!(
        !lease.exists(),
        "a clean stop must release the owner lease, or the successor waits out the full \
         TTL before it can start"
    );

    drop(fixture);
    stop_postgres();
}

/// A `table_conditions` filter restricts which rows a startup backfill reads.
///
/// # What makes the assertion sound
///
/// All three rows are committed before the pipeline starts, so the stream cannot deliver
/// any of them. Row 900 is excluded by the filter. Removing `with_table_condition` from
/// `src/commands/run.rs` delivers three rows and fails the final assertion — the wait
/// deliberately settles before counting, so a late third row is caught rather than missed
/// by a `>= 2` bound.
#[test]
fn a_startup_backfill_reads_only_the_rows_its_filter_selects() {
    if !setup() {
        return;
    }
    psql(
        "ALTER TABLE public.orders DROP CONSTRAINT orders_pkey, ADD PRIMARY KEY (id) INCLUDE (note)",
    );

    psql(
        "INSERT INTO public.orders VALUES
           (900,'excluded-by-filter'),
           (901,'backfill-a'),
           (902,'backfill-b');",
    );

    let fixture = Fixture::with_extras(
        "streaming_replication",
        "it_snapshot_filter",
        Extras {
            admin_port: None,
            toml: r#"
[incremental_snapshot]
tables = ["public.orders"]
chunk_size = 2

[incremental_snapshot.table_conditions]
"public.orders" = "t.id >= 901"
"#
            .to_string(),
        },
    );

    let child = fixture.spawn();
    fixture.wait_for(2, Duration::from_secs(60));
    // Settle, so an excluded row arriving late is caught rather than raced past.
    std::thread::sleep(Duration::from_secs(3));
    let captured = fixture.captured();
    shutdown(child);

    assert_eq!(fixture.primary_keys(), vec![vec!["id"], vec!["id"]]);
    let mut notes: Vec<String> = captured.iter().map(|(_, _, note)| note.clone()).collect();
    notes.sort();
    assert_eq!(
        notes,
        vec!["backfill-a".to_string(), "backfill-b".to_string()],
        "the backfill must read exactly the filtered rows: {captured:#?}"
    );

    drop(fixture);
    stop_postgres();
}

/// The primary key of a `REPLICA IDENTITY FULL` table is its **primary key**, not every column.
///
/// # Why this needs a live server
///
/// pgoutput's `RELATION` message flags each column as part of the *replica identity*, and
/// under `REPLICA IDENTITY FULL` PostgreSQL sets that flag on every column — its own source
/// says "all columns are sent as part of key". Reading the flag as "part of the primary key"
/// makes every streamed event from a `FULL` table claim a key of the whole row, e.g.
/// `"primary_key":["id","note"]` for a table whose key is `id`. Nothing short of a real
/// pgoutput stream produces that message.
///
/// # What it costs when it is wrong
///
/// The Kafka message key is derived from these columns, so:
///
/// * the key changed whenever *any* column changed, which means a log-compacted topic could
///   never collapse a row's history, and one row's versions hashed to different partitions —
///   so per-key ordering, the property partitioning exists to provide, did not hold;
/// * it disagreed with the snapshot phase, which reads the real key from the catalog, so the
///   same row was keyed one way while being snapshotted and another way while streaming.
///
/// Both are silent. Nothing errors; the data just stops being addressable.
#[test]
fn a_replica_identity_full_table_reports_only_its_real_primary_key() {
    if !setup() {
        return;
    }
    psql(
        "ALTER TABLE public.orders DROP CONSTRAINT orders_pkey, ADD PRIMARY KEY (id) INCLUDE (note)",
    );

    let fixture = Fixture::new("streaming_replication", "it_pkey");
    let child = fixture.spawn();
    wait_for_slot_ready(
        &fixture,
        "it_pkey",
        "streaming_replication",
        Duration::from_secs(60),
    );

    psql(
        "INSERT INTO public.orders VALUES (1,'one');
         UPDATE public.orders SET note='one-b' WHERE id=1;
         DELETE FROM public.orders WHERE id=1;",
    );

    fixture.wait_for(3, Duration::from_secs(30));
    shutdown(child);

    let keys = fixture.primary_keys();
    assert!(!keys.is_empty(), "no events captured");
    for (index, key) in keys.iter().enumerate() {
        assert_eq!(
            key,
            &vec!["id".to_string()],
            "event {index} reported primary key {key:?}; `public.orders` has one key column \
             (`id`) and REPLICA IDENTITY FULL must not widen it to the whole row"
        );
    }

    drop(fixture);
    stop_postgres();
}

/// Silence the unused-field warning: `dir` is held to keep the temp directory alive.
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = &self.dir;
    }
}

/// Keep `Path` imported for the signature above without a stray warning.
#[allow(dead_code)]
fn _path_marker(_: &Path) {}

// Separate slots and state directories ensure neither the source nor a file
// lock can accidentally supply the exclusivity this test is checking.
#[test]
#[ignore = "scripts/test-remote-state.sh provides a second TLS database"]
fn remote_checkpoint_fences_a_second_server() {
    assert!(setup());
    let fixture = |slot| {
        let f = Fixture::new("streaming_replication", slot);
        let text = std::fs::read_to_string(&f.config)
            .unwrap()
            .replace("[state]", "[state.offset]");
        std::fs::write(
            &f.config,
            format!(
                r#"{text}
[state.offset.backend.postgresql]
url = {{ env = "TEST_STATE_PG" }}
checkpoint_table = "server"
[state.schema_history]
dir = "{}"
"#,
                f.state_path().display()
            ),
        )
        .unwrap();
        f
    };
    let a = fixture("first_owner");
    let b = fixture("second_owner");
    let command = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .args(args)
            .arg("--config-file")
            .arg(&a.config)
            .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
            .output()
            .unwrap()
    };
    let doctor = |code: &str, success: bool| {
        let out = command(&["doctor", "state", "--json"]);
        assert_eq!(out.status.success(), success, "{out:?}");
        assert!(out.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&out.stdout).contains("fixture"));
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["code"], code, "{report}");
    };
    doctor("checkpoint_missing", false);
    let init = command(&["init-state"]);
    assert!(init.status.success(), "{init:?}");
    assert!(!command(&["init-state", "--force"]).status.success());
    doctor("checkpoint_available", true);

    // A start the source refuses must give the checkpoint back: the next start would otherwise
    // wait for the lease to run out.
    let mut refused = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .args(["run", "--config-file"])
        .arg(&a.config)
        .env("RUSTCDC_IT_PG_PASSWORD", "wrong")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while refused.try_wait().unwrap().is_none() {
        if start.elapsed() > Duration::from_secs(60) {
            shutdown(refused);
            panic!("the start with a wrong password did not end");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!refused.wait().unwrap().success());
    doctor("checkpoint_available", true);

    let first = a.spawn();
    wait_for_slot_ready(
        &a,
        "first_owner",
        "streaming_replication",
        Duration::from_secs(30),
    );
    doctor("checkpoint_held", false);
    let mut second = b.spawn();
    let start = Instant::now();
    while second.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(100));
    }
    let refused = second.try_wait().unwrap();
    if refused.is_none() {
        shutdown(second);
    }
    psql("INSERT INTO public.orders VALUES (1,'winner');");
    a.wait_for(1, Duration::from_secs(30));
    shutdown(first);
    stop_postgres();
    assert!(refused.is_some_and(|s| !s.success()));
    assert!(b.stderr().contains("ownership_conflict"), "{}", b.stderr());
    assert!(!b.stderr().contains("fixture"));
    assert!(b.primary_keys().is_empty());
    let read = command(&["inspect-checkpoint"]);
    assert!(
        read.status.success()
            && String::from_utf8_lossy(&read.stdout).contains("Committed event count: 1"),
        "{read:?}"
    );
}

#[test]
fn doctor_reports_independent_catalog_faults_without_provisioning() {
    if !setup() {
        return;
    }
    let fixture = Fixture::new("streaming_replication", "doctor_missing");
    let probe = || {
        let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .args(["doctor", "pipeline", "--json", "-c"])
            .arg(&fixture.config)
            .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stderr.is_empty());
        serde_json::from_slice::<Vec<serde_json::Value>>(&out.stdout).unwrap()
    };
    let rows = probe();
    assert_eq!(rows[0]["status"], "pass", "{rows:?}");
    assert_eq!(rows[1]["status"], "pass");
    assert_eq!(rows[2]["code"], "postgres_slot_missing");
    assert_eq!(rows[3]["status"], "pass");
    assert!(rows.iter().all(|row| row["scope"] != "source.snapshot"));
    let base = std::fs::read_to_string(&fixture.config).unwrap();
    std::fs::write(
        &fixture.config,
        format!("snapshot_tables = ['orders']\n{base}"),
    )
    .unwrap();
    psql("DROP PUBLICATION cdc_pub; ALTER ROLE cdc_user NOREPLICATION;");
    let rows = probe();
    assert_eq!(rows[0]["code"], "postgres_role_missing");
    assert_eq!(rows[1]["code"], "postgres_publication_missing");
    assert!(rows[4..8].iter().all(|row| row["status"] == "skipped"));
    assert_eq!(rows[2]["code"], "postgres_slot_missing");
    assert_eq!(
        psql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='doctor_missing'"),
        "0"
    );
    psql("ALTER ROLE cdc_user SUPERUSER NOREPLICATION;");
    assert_eq!(probe()[0]["status"], "pass");
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    psql("CREATE PUBLICATION \"a'b\" FOR TABLE public.orders;");
    std::fs::write(&fixture.config, text.replace("cdc_pub", "a'b")).unwrap();
    let rows = probe();
    assert_eq!(rows[1]["code"], "postgres_publication_visible");
    assert_eq!(rows[4]["code"], "postgres_tables_covered");
    assert_eq!(rows[7]["code"], "postgres_snapshot_covered");
    std::fs::write(&fixture.config, text.replace("plaintext", "tls")).unwrap();
    let rows = probe();
    assert_eq!(rows[0]["status"], "unknown");
    assert_eq!(rows[4]["status"], "unknown");
    assert_eq!(rows[7]["code"], "postgres_snapshot_unknown");
    stop_postgres();
}

#[cfg(feature = "postgres")]
#[test]
fn doctor_checks_the_slot_binding_and_observes_release() {
    if !setup() {
        return;
    }
    let slot = "sentinel_slot";
    let fixture = Fixture::new("streaming_replication", slot);
    let probe = |expected: &str, status: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .args(["doctor", "pipeline", "--json", "-c"])
            .arg(&fixture.config)
            .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
            .output()
            .unwrap();
        let expected_exit = if status == "pass" { 0 } else { 1 };
        assert_eq!(out.status.code(), Some(expected_exit), "{out:?}");
        assert!(out.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&out.stdout).contains("sentinel"));
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(rows[2]["code"], expected, "{rows:?}");
        assert_eq!(rows[2]["status"], status);
        assert_eq!(rows[2]["scope"], "source.slot");
    };
    psql("SELECT pg_create_physical_replication_slot('sentinel_slot')");
    probe("postgres_slot_physical", "fail");
    psql("SELECT pg_drop_replication_slot('sentinel_slot')");
    psql("SELECT pg_create_logical_replication_slot('sentinel_slot', 'test_decoding')");
    probe("postgres_slot_wrong_plugin", "fail");
    assert_eq!(
        psql("SELECT plugin FROM pg_replication_slots WHERE slot_name='sentinel_slot'"),
        "test_decoding"
    );
    psql("SELECT pg_drop_replication_slot('sentinel_slot')");
    psql("SELECT pg_create_logical_replication_slot('sentinel_slot', 'pgoutput')");
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    std::fs::write(
        &fixture.config,
        text.replace("database = \"cdc\"", "database = \"postgres\""),
    )
    .unwrap();
    probe("postgres_slot_wrong_database", "fail");
    std::fs::write(&fixture.config, &text).unwrap();
    let position = || {
        psql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='sentinel_slot'")
    };
    let before = position();
    probe("postgres_slot_compatible", "pass");
    assert_eq!(position(), before);
    let child = fixture.spawn();
    wait_for_slot_ready(
        &fixture,
        slot,
        "streaming_replication",
        Duration::from_secs(30),
    );
    probe("postgres_slot_active", "fail");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let contender = rustcdc::PostgresConnection::new(rustcdc::PostgresSourceConfig {
        host: "127.0.0.1".into(),
        port: HOST_PORT,
        user: "cdc_user".into(),
        password: "cdc_pw".into(),
        database: "cdc".into(),
        replication_slot_name: slot.into(),
        publication_name: "cdc_pub".into(),
        transport: rustcdc::TransportConfig::plaintext(),
        ..Default::default()
    });
    let busy = runtime.block_on(contender.connect());
    shutdown(child);
    assert!(busy.unwrap_err().is_recoverable());
    wait_for_slot_released(slot, Duration::from_secs(20));
    probe("postgres_slot_compatible", "pass");
    runtime.block_on(contender.connect()).unwrap();
    runtime.block_on(contender.close());

    psql("ALTER SYSTEM SET idle_replication_slot_timeout = '1s'");
    psql("SELECT pg_reload_conf()");
    let deadline = Instant::now() + Duration::from_secs(15);
    while psql(
        "SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name='sentinel_slot'",
    ) != "idle_timeout"
    {
        assert!(Instant::now() < deadline, "slot did not time out");
        std::thread::sleep(Duration::from_millis(500));
        psql("CHECKPOINT");
    }
    probe("postgres_slot_invalidated", "fail");
    stop_postgres();
}

#[test]
fn doctor_checks_publication_coverage_without_disclosing_peer_data() {
    if !setup() {
        return;
    }
    let fixture = Fixture::new("streaming_replication", "unused_slot");
    let base = std::fs::read_to_string(&fixture.config).unwrap();
    let probe = |include: &str, exclude: &str| {
        let config = base.replace(r#"["public.orders"]"#, include).replace(
            "table_exclude_list = []",
            &format!("table_exclude_list = {exclude}"),
        );
        std::fs::write(&fixture.config, config).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .args(["doctor", "pipeline", "--json", "-c"])
            .arg(&fixture.config)
            .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&out.stdout).contains("sentinel"));
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(rows[4]["scope"], "source.tables", "{rows:?}");
        assert_eq!(rows[5]["scope"], "source.replica_identity");
        assert_eq!(rows[6]["scope"], "source.projection");
        rows
    };
    psql(
        "ALTER ROLE cdc_user NOREPLICATION; ALTER ROLE cdc_user SET default_transaction_read_only = on; CREATE TABLE public.sentinel_changes(id int PRIMARY KEY DEFERRABLE, note text); ALTER PUBLICATION cdc_pub ADD TABLE public.sentinel_changes;",
    );
    let rows = probe(
        r#"["PUBLIC.ord*", "sentinel_changes","public.absent"]"#,
        r#"["*"]"#,
    );
    assert_eq!(rows[0]["code"], "postgres_role_missing");
    assert_eq!(rows[4]["code"], "postgres_include_unmatched");
    assert_eq!(rows[4]["coverage"]["first_unmatched_include"], 2);
    assert_eq!(rows[4]["coverage"]["selected"], 2);
    assert_eq!(rows[5]["code"], "postgres_identity_missing");
    assert_eq!(rows[4]["coverage"]["missing_identity"], 1);
    let terminal = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .args(["doctor", "pipeline", "-c"])
        .arg(&fixture.config)
        .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
        .output()
        .unwrap();
    let text = String::from_utf8(terminal.stdout).unwrap();
    assert_eq!(terminal.status.code(), Some(1));
    assert!(terminal.stderr.is_empty());
    assert!(!text.contains("sentinel"));
    assert!(text.contains("table_include_list[2]"));
    assert!(text.contains("postgres_identity_missing"));
    psql("ALTER TABLE public.orders ADD COLUMN derived bigint GENERATED ALWAYS AS (id * 2) STORED");
    let rows = probe("[]", r#"["sentinel*"]"#);
    assert_eq!(rows[6]["code"], "postgres_projection_clear");
    assert_eq!(rows[4]["code"], "postgres_tables_covered");
    assert_eq!(rows[4]["coverage"]["selected"], 1);
    assert_eq!(rows[5]["status"], "pass");
    let rows = probe("[]", r#"["*"]"#);
    assert_eq!(rows[4]["code"], "postgres_tables_excluded");
    assert_eq!(rows[5]["status"], "skipped");

    psql("ALTER PUBLICATION cdc_pub SET (publish='insert')");
    assert_eq!(
        probe("[]", "[]")[5]["code"],
        "postgres_identity_not_required"
    );
    psql(
        "ALTER PUBLICATION cdc_pub SET (publish='delete'); ALTER TABLE public.sentinel_changes REPLICA IDENTITY FULL",
    );
    assert_eq!(probe("[]", "[]")[5]["status"], "pass");
    psql(
        "CREATE UNIQUE INDEX changes_idx ON public.sentinel_changes(id); ALTER TABLE public.sentinel_changes REPLICA IDENTITY USING INDEX changes_idx",
    );
    assert_eq!(probe("[]", "[]")[5]["status"], "pass");
    psql("ALTER TABLE public.orders REPLICA IDENTITY NOTHING");
    assert_eq!(probe("[]", "[]")[5]["code"], "postgres_identity_missing");
    psql(
        "ALTER TABLE public.orders REPLICA IDENTITY DEFAULT; ALTER PUBLICATION cdc_pub SET TABLE public.orders (id) WHERE (id > 0)",
    );
    let rows = probe("[]", "[]");
    assert_eq!(rows[5]["status"], "pass");
    assert_eq!(rows[4]["coverage"]["row_filters"], 1);
    assert_eq!(rows[4]["coverage"]["column_lists"], 1);
    assert_eq!(rows[6]["code"], "postgres_projection_review");
    assert_eq!(rows[6]["status"], "unknown");
    psql("ALTER PUBLICATION cdc_pub DROP TABLE public.orders");
    assert_eq!(probe("[]", "[]")[4]["code"], "postgres_publication_empty");

    psql(
        "CREATE SCHEMA sentinel; CREATE TABLE sentinel.root(id int primary key) PARTITION BY RANGE(id); CREATE TABLE sentinel.leaf PARTITION OF sentinel.root DEFAULT; ALTER PUBLICATION cdc_pub ADD TABLES IN SCHEMA sentinel;",
    );
    assert_eq!(
        probe(r#"["sentinel.leaf"]"#, "[]")[4]["code"],
        "postgres_tables_covered"
    );
    psql("ALTER PUBLICATION cdc_pub SET (publish_via_partition_root=true)");
    let rows = probe(r#"["sentinel.root"]"#, "[]");
    assert_eq!(rows[4]["code"], "postgres_tables_covered");
    assert_eq!(rows[4]["coverage"]["published"], 1);
    psql("REVOKE SELECT ON pg_catalog.pg_publication_tables FROM PUBLIC");
    let rows = probe("[]", "[]");
    assert_eq!(rows[1]["status"], "pass");
    assert_eq!(rows[4]["status"], "unknown");
    assert_eq!(rows[5]["status"], "unknown");
    assert_eq!(psql("SELECT count(*) FROM pg_replication_slots"), "0");
    stop_postgres();
}

#[test]
fn doctor_checks_startup_snapshot_coverage_in_configuration_order() {
    if !setup() {
        return;
    }
    let fixture = Fixture::new("streaming_replication", "unused_slot");
    let base = std::fs::read_to_string(&fixture.config).unwrap();
    psql(
        "CREATE TABLE public.sentinel_extra(id int); ALTER TABLE public.sentinel_extra REPLICA IDENTITY FULL; ALTER PUBLICATION cdc_pub ADD TABLE public.sentinel_extra; ALTER ROLE cdc_user SET default_transaction_read_only = on",
    );
    let check = |config: String, code: &str, index: Option<usize>| {
        std::fs::write(&fixture.config, config).unwrap();
        for json in [true, false] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_rustcdc"));
            cmd.args(["doctor", "pipeline"]);
            if json {
                cmd.arg("--json");
            }
            let out = cmd
                .arg("-c")
                .arg(&fixture.config)
                .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
                .output()
                .unwrap();
            let text = String::from_utf8(out.stdout).unwrap();
            assert!(
                !text.contains("sentinel") && out.stderr.is_empty(),
                "{text}"
            );
            assert!(text.contains(code), "expected {code} in {text}");
            if index.is_some() {
                assert_eq!(out.status.code(), Some(1));
            }
            if json {
                let rows: Vec<serde_json::Value> = serde_json::from_str(&text).unwrap();
                let row = rows
                    .iter()
                    .find(|r| r["scope"] == "source.snapshot")
                    .unwrap();
                assert_eq!(row["code"], code);
                assert_eq!(row["snapshot_index"].as_u64(), index.map(|i| i as u64));
            } else if let Some(i) = index {
                assert!(text.contains(&format!("[{i}]")));
            }
        }
    };
    check(
        format!("snapshot_tables = ['orders', 'public.\"orders\"']\n{base}"),
        "postgres_snapshot_covered",
        None,
    );
    let config = format!(
        "{base}\n[incremental_snapshot]\ntables = ['public.orders','public.sentinel_extra','public.sentinel_absent']"
    );
    check(config.clone(), "postgres_snapshot_excluded", Some(1));
    let all = config.replace(r#"["public.orders"]"#, r#"["PUBLIC.*"]"#);
    check(all.clone(), "postgres_snapshot_key_missing", Some(1));
    psql("ALTER TABLE public.sentinel_extra ADD PRIMARY KEY(id)");
    check(all.clone(), "postgres_snapshot_unpublished", Some(2));
    check(
        all.replace("sentinel_absent", "sentinel;bad"),
        "postgres_snapshot_invalid",
        Some(2),
    );
    stop_postgres();
}

#[test]
fn doctor_never_projects_a_truncated_selection_onto_routes() {
    if !setup() {
        return;
    }
    let fixture = Fixture::new("streaming_replication", "doctor_projection_limit");
    let base = std::fs::read_to_string(&fixture.config).unwrap();
    let config = base.replace(r#"["public.orders"]"#, r#"["public.*"]"#);
    let config = format!(
        r#"{config}
[[sinks]]
name="sentinel"
type="kafka"
topic="events.${{table}}"
brokers="127.0.0.1:1"
[[pipeline.routes]]
table_pattern="public.*"
sink="sentinel"
"#
    );
    std::fs::write(&fixture.config, config).unwrap();
    psql("DROP PUBLICATION cdc_pub; CREATE PUBLICATION cdc_pub FOR ALL TABLES;
          DO $$ BEGIN FOR i IN 1..4096 LOOP EXECUTE format('CREATE TABLE sentinel_%s(id int)', i); END LOOP; END $$;");
    let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .args(["doctor", "pipeline", "--json", "-c"])
        .arg(&fixture.config)
        .env("RUSTCDC_IT_PG_PASSWORD", "cdc_pw")
        .output()
        .unwrap();
    stop_postgres();
    assert_eq!(out.status.code(), Some(1));
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows[4]["coverage"]["selected"], 4097, "{rows:?}");
    assert_eq!(rows.last().unwrap()["code"], "kafka_selection_unknown");
    assert!(!String::from_utf8_lossy(&out.stdout).contains("sentinel"));
}
