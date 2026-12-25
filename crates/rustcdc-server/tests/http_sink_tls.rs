//! The HTTP sink against a receiver whose certificate a private CA signed.

#[path = "fixtures/private_pki.rs"]
mod private_pki;

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use axum::{Router, routing::post};
use rustcdc::core::{Event, Operation, SourceMetadata};
use rustcdc::sink::SinkAdapter;
use rustcdc_server::config::sink::SinkConfig;
use rustcdc_server::sink::HttpSink;

/// Serves over TLS and returns its URL, its CA and the number of requests it accepted.
async fn receiver() -> (String, String, Arc<AtomicUsize>) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (ca, certificate, key) = private_pki::private_pki();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&accepted);
    let app = Router::new().route(
        "/events",
        post(move || async move {
            count.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let tls =
        axum_server::tls_rustls::RustlsConfig::from_pem(certificate.into_bytes(), key.into_bytes())
            .await
            .expect("server TLS");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().expect("addr").port();
    let server = axum_server::from_tcp_rustls(listener, tls).expect("listener");
    tokio::spawn(async move {
        let _ = server.serve(app.into_make_service()).await;
    });
    (format!("https://127.0.0.1:{port}/events"), ca, accepted)
}

/// Loads the sink the way an operator writes it.
fn sink(url: &str, dir: &std::path::Path, ca: Option<&str>) -> Result<HttpSink, String> {
    let ca = match ca {
        Some(pem) => {
            let path = dir.join("ca.pem");
            std::fs::write(&path, pem).expect("CA file");
            format!("ca_cert_file = \"{}\"", path.display())
        }
        None => String::new(),
    };
    std::fs::write(dir.join("password"), "unused").expect("password file");
    let config = dir.join("cdc.toml");
    std::fs::write(
        &config,
        format!(
            r#"
api_version = "v1"
[source.postgres]
host = "localhost"
user = "cdc"
password = {{ file = "password" }}
database = "app"
replication_slot_name = "slot"
publication_name = "pub"
[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = "{url}"
max_retries = 0
{ca}
[state]
dir = "{}"
"#,
            dir.display()
        ),
    )
    .expect("config");
    let config = rustcdc_server::config::load(&config).map_err(|error| error.to_string())?;
    let SinkConfig::Http(http) = config.sink else {
        panic!("an http sink");
    };
    HttpSink::new(&http).map_err(|error| error.to_string())
}

fn event() -> Event {
    Event::builder("orders", Operation::Insert)
        .after(serde_json::json!({"id": 1}))
        .source(SourceMetadata::new("postgres", "0/1", 1))
        .ts(1)
        .build()
}

#[tokio::test]
async fn a_receiver_behind_a_private_ca_is_trusted_through_its_file_only() {
    let (url, ca, accepted) = receiver().await;
    let dir = tempfile::tempdir().expect("tempdir");

    let mut untrusting = sink(&url, dir.path(), None).expect("sink");
    let refused = async {
        untrusting.send(&event()).await?;
        untrusting.flush().await
    }
    .await;
    assert!(refused.is_err(), "an unknown issuer");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);

    let mut trusting = sink(&url, dir.path(), Some(&ca)).expect("sink");
    trusting.send(&event()).await.expect("send");
    trusting.flush().await.expect("delivered");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_ca_file_without_a_certificate_fails_the_start() {
    let dir = tempfile::tempdir().expect("tempdir");
    let error = sink("https://example.com/events", dir.path(), Some("not a PEM"))
        .err()
        .expect("refused");
    assert!(error.contains("ca_cert_file"), "{error}");
}
