//! The admin client commands, run as the binary against a mock admin API: which bearer token
//! they present, and that none is ever taken from the command line.

use std::net::SocketAddr;
use std::process::Output;
use std::sync::{Arc, Mutex};

use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::{get, post};
use serde_json::json;

const READ_VARIABLE: &str = "RUSTCDC_ADMIN_READ_TOKEN";
const WRITE_VARIABLE: &str = "RUSTCDC_ADMIN_WRITE_TOKEN";

/// Every `Authorization` header the mock admin API received, in order.
#[derive(Default)]
struct Seen(Mutex<Vec<Option<String>>>);

impl Seen {
    fn record(&self, headers: &HeaderMap) {
        let value = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        self.0.lock().unwrap().push(value);
    }

    fn all(&self) -> Vec<Option<String>> {
        self.0.lock().unwrap().clone()
    }
}

async fn serve() -> (SocketAddr, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let app = Router::new()
        .route(
            "/status",
            get(
                |State(seen): State<Arc<Seen>>, headers: HeaderMap| async move {
                    seen.record(&headers);
                    Json(json!({"state": "running"}))
                },
            ),
        )
        .route(
            "/signals",
            post(
                |State(seen): State<Arc<Seen>>, headers: HeaderMap| async move {
                    seen.record(&headers);
                    Json(json!({"signal_id": "s-1", "status": "STARTED"}))
                },
            ),
        )
        .with_state(Arc::clone(&seen));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, app).await });
    (addr, seen)
}

/// Runs the binary with both token variables cleared unless `env` sets them: the test
/// process inherits a write token from `.cargo/config.toml`.
async fn rustcdc(addr: SocketAddr, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_rustcdc"));
    command
        .args(args)
        .args(["--admin-url", &format!("http://{addr}")])
        .env_remove(READ_VARIABLE)
        .env_remove(WRITE_VARIABLE);
    for (name, value) in env {
        command.env(name, value);
    }
    tokio::task::spawn_blocking(move || command.output().expect("run rustcdc"))
        .await
        .expect("join")
}

#[tokio::test(flavor = "multi_thread")]
async fn status_presents_the_read_token_from_the_environment() {
    let (addr, seen) = serve().await;
    let output = rustcdc(addr, &["status"], &[(READ_VARIABLE, "read-from-env")]).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(seen.all(), [Some("Bearer read-from-env".to_string())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_prefers_the_token_file_over_the_environment() {
    let (addr, seen) = serve().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("write.token");
    std::fs::write(&file, "write-from-file\n").expect("token file");
    let output = rustcdc(
        addr,
        &[
            "snapshot",
            "public.orders",
            "--admin-write-token-file",
            file.to_str().expect("utf-8 path"),
        ],
        &[(WRITE_VARIABLE, "write-from-env")],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(seen.all(), [Some("Bearer write-from-file".to_string())]);
}

/// A token on the command line is visible in `ps` and shell history: no flag takes one.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_on_the_command_line_is_refused() {
    let (addr, seen) = serve().await;
    for flag in [
        "--admin-read-token",
        "--admin-read-token-env",
        "--admin-write-token",
        "--admin-write-token-env",
    ] {
        let output = rustcdc(addr, &["status", flag, "secret-on-argv"], &[]).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{flag} was accepted");
        assert!(stderr.contains("unexpected argument"), "{flag}: {stderr}");
    }
    assert!(seen.all().is_empty(), "a request was sent");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blank_token_file_fails_before_any_request() {
    let (addr, seen) = serve().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("write.token");
    std::fs::write(&file, " \n\t").expect("token file");
    let output = rustcdc(
        addr,
        &[
            "snapshot",
            "public.orders",
            "--admin-write-token-file",
            file.to_str().expect("utf-8 path"),
        ],
        &[(WRITE_VARIABLE, "write-from-env")],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "a blank token file was accepted");
    assert!(stderr.contains("write.token is empty"), "{stderr}");
    assert!(!stderr.contains("write-from-env"), "{stderr}");
    assert!(seen.all().is_empty(), "a request was sent");
}

/// The refusal says where the client reads the token and which server setting it must match.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_request_names_the_variable_the_flag_and_the_setting() {
    let app = Router::new()
        .route(
            "/status",
            get(|| async { axum::http::StatusCode::UNAUTHORIZED }),
        )
        .route(
            "/signals",
            post(|| async { axum::http::StatusCode::UNAUTHORIZED }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, app).await });

    for (args, names) in [
        (
            &["status"][..],
            [READ_VARIABLE, "--admin-read-token-file", "admin.read_token"],
        ),
        (
            &["snapshot", "public.orders"][..],
            [
                WRITE_VARIABLE,
                "--admin-write-token-file",
                "admin.write_token",
            ],
        ),
    ] {
        let output = rustcdc(addr, args, &[]).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        for name in names {
            assert!(stderr.contains(name), "{args:?}: {stderr}");
        }
    }
}
