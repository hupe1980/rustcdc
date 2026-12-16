//! Schema registry credentials that renew, against an in-process HTTPS identity provider
//! and registry whose tokens live two seconds.
//!
//! The server consults the registry when a codec is built and on the first encode of each
//! subject, and the Protobuf and JSON Schema codecs resolve subjects at that first encode.
//! So the token that matters is the one in force when the first event arrives, however long
//! after startup that is. The library's registry client is consulted on every new subject
//! and schema id for as long as it lives.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::extract::{Form, Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use rustcdc::SecretString;
use rustcdc::codec::{
    AsyncCodec, RegistryToken, RegistryTokenSource, SchemaRegistryAuth, SchemaRegistryConfig,
    SchemaType,
};
use rustcdc::core::{Event, Operation, SourceMetadata};
use rustcdc_server::config::sink::SinkConfig;
use serde_json::json;

const CLIENT_ID: &str = "rustcdc-pipeline";
const CLIENT_SECRET: &str = "s3cr3t-client-credential-7f1c";
const LIFETIME: Duration = Duration::from_secs(2);
/// Registry requests in flight at once in the library test.
const CONCURRENT: usize = 32;

// ─── The identity provider and the registry ──────────────────────────────────

#[derive(Default)]
struct Mock {
    refuse_clients: bool,
    /// The token endpoint accepts the request and never answers.
    hang: bool,
    tokens: Mutex<HashMap<String, Instant>>,
    token_requests: AtomicUsize,
    /// How each token request authenticated the client: `basic` or `post`.
    client_auth_seen: Mutex<BTreeSet<&'static str>>,
    registry_requests: AtomicUsize,
    rejected: AtomicUsize,
    bearers_seen: Mutex<BTreeSet<String>>,
    clusters_seen: Mutex<BTreeSet<String>>,
    pools_seen: Mutex<BTreeSet<String>>,
    /// The registered schemas carry a data-contract rule set.
    rules: bool,
    /// What each registration stored, by the id it was given: (schema type, text).
    schemas: Mutex<HashMap<usize, (String, String)>>,
}

impl Mock {
    fn refusing() -> Self {
        Self {
            refuse_clients: true,
            ..Self::default()
        }
    }

    fn hanging() -> Self {
        Self {
            hang: true,
            ..Self::default()
        }
    }

    /// Whether the request carries a token this provider issued and that has not expired;
    /// records the Confluent Cloud routing headers either way.
    fn admit(&self, headers: &HeaderMap) -> bool {
        self.registry_requests.fetch_add(1, Ordering::SeqCst);
        let text = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        if let Some(cluster) = text("target-sr-cluster") {
            self.clusters_seen.lock().unwrap().insert(cluster);
        }
        if let Some(pool) = text("confluent-identity-pool-id") {
            self.pools_seen.lock().unwrap().insert(pool);
        }
        let bearer = text("authorization")
            .and_then(|value| value.strip_prefix("Bearer ").map(str::to_owned));
        let live = bearer.as_ref().is_some_and(|token| {
            self.tokens
                .lock()
                .unwrap()
                .get(token)
                .is_some_and(|expires| Instant::now() < *expires)
        });
        if let Some(token) = bearer {
            self.bearers_seen.lock().unwrap().insert(token);
        }
        if !live {
            self.rejected.fetch_add(1, Ordering::SeqCst);
        }
        live
    }
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error_code": 40101, "message": "token missing, unknown or expired"})),
    )
        .into_response()
}

/// The client's id and secret from an HTTP Basic header (RFC 6749 §2.3.1), recording which
/// method carried them.
fn client(mock: &Mock, headers: &HeaderMap, form: &HashMap<String, String>) -> (String, String) {
    use base64::Engine as _;
    let basic = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
        .and_then(|v| String::from_utf8(v).ok());
    let decode = |v: &str| {
        url::form_urlencoded::parse(format!("v={v}").as_bytes())
            .next()
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default()
    };
    if let Some((id, secret)) = basic.as_deref().and_then(|v| v.split_once(':')) {
        mock.client_auth_seen.lock().unwrap().insert("basic");
        return (decode(id), decode(secret));
    }
    mock.client_auth_seen.lock().unwrap().insert("post");
    let field = |name: &str| form.get(name).cloned().unwrap_or_default();
    (field("client_id"), field("client_secret"))
}

async fn token(
    State(mock): State<Arc<Mock>>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    let n = mock.token_requests.fetch_add(1, Ordering::SeqCst) + 1;
    if mock.hang {
        std::future::pending::<()>().await;
    }
    let (client_id, client_secret) = client(&mock, &headers, &form);
    let accepted = !mock.refuse_clients
        && form.get("grant_type").map(String::as_str) == Some("client_credentials")
        && client_id == CLIENT_ID
        && client_secret == CLIENT_SECRET;
    if !accepted {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": "invalid_client",
                "error_description": "client authentication failed"
            })),
        )
            .into_response();
    }
    let value = format!("token-{n}");
    mock.tokens
        .lock()
        .unwrap()
        .insert(value.clone(), Instant::now() + LIFETIME);
    Json(json!({
        "access_token": value,
        "token_type": "Bearer",
        "expires_in": LIFETIME.as_secs(),
    }))
    .into_response()
}

async fn confluent_register(
    State(mock): State<Arc<Mock>>,
    UrlPath(_subject): UrlPath<String>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    if !mock.admit(&headers) {
        return unauthorized();
    }
    let id = mock.registry_requests.load(Ordering::SeqCst);
    let kind = body["schemaType"].as_str().unwrap_or("AVRO").to_string();
    let text = body["schema"].as_str().unwrap_or_default().to_string();
    mock.schemas.lock().unwrap().insert(id, (kind, text));
    Json(json!({ "id": id })).into_response()
}

/// The registry client reads a schema back by id after registering it, for its rules.
async fn confluent_schema_by_id(
    State(mock): State<Arc<Mock>>,
    UrlPath(id): UrlPath<usize>,
    headers: HeaderMap,
) -> Response {
    if !mock.admit(&headers) {
        return unauthorized();
    }
    match mock.schemas.lock().unwrap().get(&id) {
        Some((kind, text)) => {
            let mut body = json!({ "schemaType": kind, "schema": text });
            if mock.rules {
                body["ruleSet"] = json!({ "domainRules": [{
                    "name": "encrypt-ssn", "kind": "TRANSFORM", "mode": "WRITEREAD",
                    "type": "ENCRYPT", "tags": ["PII"],
                }]});
            }
            Json(body).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Apicurio 3 addresses a schema by content id: a version search for its type, then the text.
async fn apicurio_search_versions(
    State(mock): State<Arc<Mock>>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
) -> Response {
    if !mock.admit(&headers) {
        return unauthorized();
    }
    let id: usize = query["contentId"].parse().unwrap();
    let versions = match mock.schemas.lock().unwrap().get(&id) {
        Some((kind, _)) => vec![json!({
            "globalId": id, "contentId": id, "version": "1", "artifactType": kind,
            "groupId": "default", "artifactId": "subject",
        })],
        None => Vec::new(),
    };
    Json(json!({ "versions": versions, "count": versions.len() })).into_response()
}

async fn apicurio_content_by_id(
    State(mock): State<Arc<Mock>>,
    UrlPath(id): UrlPath<usize>,
    headers: HeaderMap,
) -> Response {
    if !mock.admit(&headers) {
        return unauthorized();
    }
    match mock.schemas.lock().unwrap().get(&id) {
        Some((_, text)) => text.clone().into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn confluent_subjects(State(mock): State<Arc<Mock>>, headers: HeaderMap) -> Response {
    if !mock.admit(&headers) {
        return unauthorized();
    }
    Json(json!([])).into_response()
}

async fn apicurio_register(
    State(mock): State<Arc<Mock>>,
    UrlPath(_group): UrlPath<String>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    if !mock.admit(&headers) {
        return unauthorized();
    }
    let id = mock.registry_requests.load(Ordering::SeqCst);
    let kind = body["artifactType"].as_str().unwrap_or("AVRO").to_string();
    let text = body["firstVersion"]["content"]["content"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    mock.schemas.lock().unwrap().insert(id, (kind, text));
    Json(json!({ "version": { "globalId": id, "contentId": id } })).into_response()
}

struct Server {
    url: String,
    ca_pem: String,
    mock: Arc<Mock>,
}

/// A private CA, and a certificate for 127.0.0.1 it signs. The validity is short because
/// the macOS platform verifier enforces the CA/Browser Forum limit even for an extra root.
fn private_pki() -> (String, String, String) {
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        KeyUsagePurpose,
    };
    let now = time::OffsetDateTime::now_utc();
    let window = |params: &mut CertificateParams| {
        params.not_before = now - time::Duration::days(1);
        params.not_after = now + time::Duration::days(30);
    };

    let mut ca = CertificateParams::new(Vec::<String>::new()).expect("CA params");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    window(&mut ca);
    let ca_key = KeyPair::generate().expect("CA key");
    let ca_cert = ca.self_signed(&ca_key).expect("CA certificate");
    let issuer = Issuer::new(ca, ca_key);

    let mut leaf = CertificateParams::new(vec!["127.0.0.1".to_string()]).expect("leaf params");
    leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    leaf.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    window(&mut leaf);
    let leaf_key = KeyPair::generate().expect("leaf key");
    let leaf_cert = leaf
        .signed_by(&leaf_key, &issuer)
        .expect("leaf certificate");

    (ca_cert.pem(), leaf_cert.pem(), leaf_key.serialize_pem())
}

async fn serve(mock: Mock) -> Server {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (ca_pem, cert_pem, key_pem) = private_pki();
    let mock = Arc::new(mock);
    let app = Router::new()
        .route("/oauth/token", post(token))
        .route("/subjects", get(confluent_subjects))
        .route("/subjects/{subject}/versions", post(confluent_register))
        .route("/schemas/ids/{id}", get(confluent_schema_by_id))
        .route(
            "/apis/registry/v3/search/versions",
            get(apicurio_search_versions),
        )
        .route(
            "/apis/registry/v3/ids/contentIds/{id}",
            get(apicurio_content_by_id),
        )
        .route(
            "/apis/registry/v3/groups/{group}/artifacts",
            post(apicurio_register),
        )
        .with_state(Arc::clone(&mock));

    let tls = axum_server::tls_rustls::RustlsConfig::from_pem(
        cert_pem.into_bytes(),
        key_pem.into_bytes(),
    )
    .await
    .expect("server TLS");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().expect("addr").port();
    let server = axum_server::from_tcp_rustls(listener, tls).expect("listener");
    tokio::spawn(async move {
        let _ = server.serve(app.into_make_service()).await;
    });
    Server {
        url: format!("https://127.0.0.1:{port}"),
        ca_pem,
        mock,
    }
}

// ─── The server's path ───────────────────────────────────────────────────────

/// Writes the configuration, its CA and its client secret the way an operator would, and
/// loads it through the server's loader. The secret is a file reference.
fn load_config(
    dir: &Path,
    server: &Server,
    flavor: &str,
    routing: &str,
    oidc_extra: &str,
) -> rustcdc_server::config::AppConfig {
    let ca = dir.join("ca.pem");
    std::fs::write(&ca, &server.ca_pem).expect("CA file");
    let secret = dir.join("client-secret");
    std::fs::write(&secret, CLIENT_SECRET).expect("secret file");
    let config = dir.join("cdc.toml");
    std::fs::write(
        &config,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.orders"

[sink.codec]
type = "protobuf_confluent"

[sink.codec.registry]
url = "{url}"
flavor = "{flavor}"
ca_cert_file = "{ca}"
preflight = false
{routing}

[sink.codec.registry.oidc]
token_endpoint = "{url}/oauth/token"
client_id = "{CLIENT_ID}"
client_secret = {{ file = "{secret}" }}
{oidc_extra}

[state]
dir = "{state}"
"#,
            url = server.url,
            ca = ca.display(),
            secret = secret.display(),
            state = dir.join("state").display(),
        ),
    )
    .expect("config file");
    rustcdc_server::config::load(&config).expect("the configuration loads")
}

async fn build_codec(
    config: &rustcdc_server::config::AppConfig,
) -> Result<rustcdc::codec::BoxedAsyncCodec, String> {
    let SinkConfig::Kafka(kafka) = &config.sink else {
        panic!("a Kafka sink")
    };
    rustcdc_server::codec::build(kafka.codec.as_ref(), &kafka.topic).await
}

fn event(id: i64) -> Event {
    Event::builder("orders", Operation::Insert)
        .after(json!({"id": id}))
        .source(SourceMetadata::new("test", format!("0/{id}"), id as u64))
        .ts(id as u64)
        .schema("public")
        .primary_key(["id"])
        .build()
}

/// The first event arrives after the token obtained at startup has expired. A static token
/// fails here; a renewing credential obtains a new one and the event encodes.
/// A registered schema with data-contract rules stops the encoder: rustcdc cannot apply them,
/// and an encryption rule skipped would write plaintext.
#[tokio::test]
async fn a_schema_with_data_contract_rules_is_refused() {
    let server = serve(Mock {
        rules: true,
        ..Mock::default()
    })
    .await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load_config(dir.path(), &server, "confluent", "", "");
    let codec = build_codec(&config).await.expect("the codec builds");

    let error = codec
        .encode_async(&event(1))
        .await
        .expect_err("the rules cannot be applied");
    assert_eq!(error.kind(), rustcdc::core::ErrorKind::Terminal, "{error}");
    assert!(error.to_string().contains("encrypt-ssn"), "{error}");
}

async fn first_event_after_the_startup_token_expired(flavor: &str, routing: &str) -> Arc<Mock> {
    let server = serve(Mock::default()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load_config(dir.path(), &server, flavor, routing, "");

    let codec = build_codec(&config).await.expect("the codec builds");
    assert_eq!(
        server.mock.token_requests.load(Ordering::SeqCst),
        1,
        "startup obtains the first token"
    );

    tokio::time::sleep(LIFETIME + Duration::from_millis(500)).await;
    codec
        .encode_async(&event(1))
        .await
        .expect("the first event encodes after the startup token expired");
    codec
        .encode_async(&event(2))
        .await
        .expect("the second event encodes");

    let mock = &server.mock;
    assert_eq!(
        mock.rejected.load(Ordering::SeqCst),
        0,
        "no request was refused"
    );
    assert!(
        mock.registry_requests.load(Ordering::SeqCst) >= 1,
        "the registry was consulted"
    );
    assert_eq!(
        mock.token_requests.load(Ordering::SeqCst),
        2,
        "one exchange at startup, one when the registry was first consulted"
    );
    Arc::clone(&server.mock)
}

#[tokio::test]
async fn a_confluent_registry_renews_the_token_for_the_first_event() {
    let mock = first_event_after_the_startup_token_expired(
        "confluent",
        "logical_cluster = \"lsrc-x1y2z3\"\nidentity_pool = \"pool-AbC9\"",
    )
    .await;
    assert_eq!(
        *mock.clusters_seen.lock().unwrap(),
        BTreeSet::from(["lsrc-x1y2z3".to_string()])
    );
    assert_eq!(
        *mock.pools_seen.lock().unwrap(),
        BTreeSet::from(["pool-AbC9".to_string()])
    );
    assert_eq!(
        *mock.client_auth_seen.lock().unwrap(),
        BTreeSet::from(["basic"]),
        "the default is HTTP Basic, which every provider must accept"
    );
}

/// `client_auth = "post"` sends the id and secret in the form, for providers that only take
/// that.
#[tokio::test]
async fn client_auth_post_sends_the_secret_in_the_form() {
    let server = serve(Mock::default()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load_config(
        dir.path(),
        &server,
        "confluent",
        "",
        "client_auth = \"post\"",
    );
    build_codec(&config).await.expect("the codec builds");
    assert_eq!(
        *server.mock.client_auth_seen.lock().unwrap(),
        BTreeSet::from(["post"])
    );
}

#[tokio::test]
async fn an_apicurio_registry_renews_the_token_for_the_first_event() {
    let mock = first_event_after_the_startup_token_expired("apicurio", "").await;
    assert!(mock.clusters_seen.lock().unwrap().is_empty());
}

/// A refused client fails at startup, naming the identity provider's reason, and the error
/// carries no secret.
#[tokio::test]
async fn a_refused_registry_credential_fails_startup_without_the_secret() {
    let server = serve(Mock::refusing()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load_config(dir.path(), &server, "confluent", "", "");

    let error = match build_codec(&config).await {
        Ok(_) => panic!("a refused client must fail the codec build"),
        Err(error) => error,
    };
    assert!(error.contains("invalid_client"), "{error}");
    assert!(error.contains("/oauth/token"), "{error}");
    assert!(!error.contains(CLIENT_SECRET), "{error}");
    assert_eq!(server.mock.registry_requests.load(Ordering::SeqCst), 0);
}

/// An identity provider that accepts the connection and never answers fails startup after
/// `request_timeout_ms`, not never.
#[tokio::test]
async fn a_token_endpoint_that_never_answers_fails_startup_after_its_timeout() {
    let server = serve(Mock::hanging()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = load_config(
        dir.path(),
        &server,
        "confluent",
        "",
        "request_timeout_ms = 300",
    );

    let started = Instant::now();
    let outcome = tokio::time::timeout(Duration::from_secs(5), build_codec(&config))
        .await
        .expect("the exchange is bounded by request_timeout_ms");
    let Err(error) = outcome else {
        panic!("a token endpoint that never answers must fail the codec build")
    };
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert!(error.contains("/oauth/token"), "{error}");
    assert_eq!(server.mock.registry_requests.load(Ordering::SeqCst), 0);
}

// ─── The library's path ──────────────────────────────────────────────────────

/// A library token callback against the mock identity provider.
fn token_fetch(
    server: &Server,
) -> impl Fn() -> futures::future::BoxFuture<'static, rustcdc::core::Result<RegistryToken>>
+ Send
+ Sync
+ 'static {
    let http = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(server.ca_pem.as_bytes()).expect("CA"))
        .build()
        .expect("token client");
    let endpoint = format!("{}/oauth/token", server.url);
    move || {
        let http = http.clone();
        let endpoint = endpoint.clone();
        Box::pin(async move {
            let body: serde_json::Value = http
                .post(&endpoint)
                .form(&[
                    ("grant_type", "client_credentials"),
                    ("client_id", CLIENT_ID),
                    ("client_secret", CLIENT_SECRET),
                ])
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| rustcdc::core::Error::ConfigError(e.to_string()))?
                .json()
                .await
                .map_err(|e| rustcdc::core::Error::ConfigError(e.to_string()))?;
            Ok(RegistryToken::new(
                SecretString::new(body["access_token"].as_str().unwrap_or_default()),
                Duration::from_secs(body["expires_in"].as_u64().unwrap_or(0)),
            ))
        })
    }
}

/// A library client that registers 32 new subjects at once every 250 ms for five token
/// lifetimes: no request is refused, and the 32 concurrent callers share one renewal, about
/// twice a lifetime, not one per request.
#[tokio::test]
async fn a_library_client_renews_across_five_lifetimes() {
    let server = serve(Mock::default()).await;
    let source = RegistryTokenSource::new(token_fetch(&server)).logical_cluster("lsrc-lib");

    let mut config = SchemaRegistryConfig::new(server.url.as_str(), "orders")
        .with_ca_certificate_pem(server.ca_pem.as_bytes().to_vec());
    config.auth = Some(SchemaRegistryAuth::Renewing(source));
    let client = config.build().expect("client");

    let lifetimes = 5;
    let started = Instant::now();
    let mut tick = 0;
    while started.elapsed() < LIFETIME * lifetimes {
        tick += 1;
        let client = &client;
        let requests = (0..CONCURRENT).map(|i| async move {
            client
                .register_schema(
                    &format!("subject-{tick}-{i}"),
                    r#"{"type":"string"}"#,
                    SchemaType::Avro,
                    &[],
                )
                .await
                .map_err(|e| format!("request {tick}/{i}: {e}"))
        });
        for outcome in futures::future::join_all(requests).await {
            outcome.unwrap_or_else(|e| panic!("after {:?}: {e}", started.elapsed()));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let subject = tick * CONCURRENT;

    let mock = &server.mock;
    let tokens = mock.token_requests.load(Ordering::SeqCst);
    assert_eq!(
        mock.rejected.load(Ordering::SeqCst),
        0,
        "no request was refused"
    );
    assert!(
        mock.bearers_seen.lock().unwrap().len() >= lifetimes as usize,
        "a new token every lifetime: {:?}",
        mock.bearers_seen.lock().unwrap()
    );
    assert!(
        tokens <= 2 * lifetimes as usize + 1,
        "{tokens} token requests for {subject} registry requests over {lifetimes} lifetimes"
    );
    assert_eq!(
        *mock.clusters_seen.lock().unwrap(),
        BTreeSet::from(["lsrc-lib".to_string()])
    );
}

/// A token callback that never completes fails the request after `refresh_timeout` as a
/// timeout, which the encoder maps to a transient error, not as a refused credential.
#[tokio::test]
async fn a_library_token_callback_that_never_returns_fails_as_transient() {
    let source = RegistryTokenSource::new(|| async {
        std::future::pending::<rustcdc::core::Result<RegistryToken>>().await
    })
    .refresh_timeout(Duration::from_millis(300));
    let server = serve(Mock::default()).await;
    let mut config = SchemaRegistryConfig::new(server.url.as_str(), "orders")
        .with_ca_certificate_pem(server.ca_pem.as_bytes().to_vec());
    config.auth = Some(SchemaRegistryAuth::Renewing(source));
    let client = config.build().expect("client");

    let started = Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        client.register_schema(
            "orders-value",
            r#"{"type":"string"}"#,
            SchemaType::Avro,
            &[],
        ),
    )
    .await
    .expect("the callback is bounded by refresh_timeout")
    .expect_err("no token, no request");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    // The registry was never asked: the token ran out of time, it was not refused.
    assert!(
        matches!(&error, rustcdc::codec::SchemaRegError::Token(e) if e.is_timeout()),
        "{error:?}"
    );
    assert_eq!(server.mock.registry_requests.load(Ordering::SeqCst), 0);
}

/// One token, then every renewal fails (or never returns): requests keep succeeding on the
/// current token until it expires, then fail, and the registry never sees an expired one.
async fn a_failed_renewal_serves_the_current_token_until_it_expires(hang: bool) {
    let server = serve(Mock::default()).await;
    let first = token_fetch(&server);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let source = RegistryTokenSource::new(move || {
        let first_call = counted.fetch_add(1, Ordering::SeqCst) == 0;
        let fetched = first_call.then(&first);
        async move {
            match fetched {
                Some(fetched) => fetched.await,
                None if hang => std::future::pending().await,
                None => Err(rustcdc::core::Error::ConfigError(
                    "identity provider down".into(),
                )),
            }
        }
    })
    .refresh_timeout(Duration::from_millis(200));
    let mut config = SchemaRegistryConfig::new(server.url.as_str(), "orders")
        .with_ca_certificate_pem(server.ca_pem.as_bytes().to_vec());
    config.auth = Some(SchemaRegistryAuth::Renewing(source));
    let client = config.build().expect("client");

    let started = Instant::now();
    let client = &client;
    let register = |n: u32| async move {
        client
            .register_schema(
                &format!("subject-{n}"),
                r#"{"type":"string"}"#,
                SchemaType::Avro,
                &[],
            )
            .await
    };
    register(0).await.expect("the first token");
    // Past the renewal point (half the lifetime), before expiry.
    for (n, at) in [(1, 1_200), (2, 1_500)] {
        tokio::time::sleep_until((started + Duration::from_millis(at)).into()).await;
        register(n)
            .await
            .unwrap_or_else(|e| panic!("{n} at {:?}, before expiry: {e}", started.elapsed()));
    }
    tokio::time::sleep_until((started + LIFETIME + Duration::from_millis(300)).into()).await;
    let error = register(3)
        .await
        .expect_err("after expiry there is no token to serve");
    // A stall stays retryable; a refusal does not.
    assert!(
        matches!(
            &error,
            rustcdc::codec::SchemaRegError::Token(e) if e.is_timeout() == hang && e.is_retryable() == hang
        ),
        "{error:?}"
    );
    assert!(calls.load(Ordering::SeqCst) >= 2, "a renewal was attempted");
    assert_eq!(server.mock.rejected.load(Ordering::SeqCst), 0);
    assert_eq!(server.mock.registry_requests.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_refused_renewal_serves_the_current_token_until_it_expires() {
    a_failed_renewal_serves_the_current_token_until_it_expires(false).await;
}

#[tokio::test]
async fn a_stalled_renewal_serves_the_current_token_until_it_expires() {
    a_failed_renewal_serves_the_current_token_until_it_expires(true).await;
}
