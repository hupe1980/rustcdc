use std::path::{Path, PathBuf};

use rustcdc::SecretString;

use crate::{cli::StatusArgs, error::AppError};

pub async fn execute(args: StatusArgs) -> Result<(), AppError> {
    let url = format!("{}/status", args.admin_url.trim_end_matches('/'));
    let tls = AdminTlsClientConfig::from(&args.admin_tls);
    let auth = AdminAuthClientConfig::resolve(&args.admin_auth)?;

    let resp = http_get(&url, &tls, &auth).await?;

    let body: serde_json::Value = serde_json::from_str(&resp)
        .map_err(|e| AppError::Other(format!("invalid JSON from status endpoint: {e}")))?;

    println!("{}", serde_json::to_string_pretty(&body).unwrap_or(resp));

    if args.require_running {
        let state = body
            .get("state")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        if state != "running" {
            return Err(AppError::Other(format!(
                "instance state is '{state}', expected 'running'\n\
                 remediation: inspect `/status` slo.reasons or request graceful shutdown via SIGTERM/CTRL-C to the runtime process"
            )));
        }
    }

    Ok(())
}

// ── Admin HTTP client ─────────────────────────────────────────────────────────

#[derive(Debug, thiserror::Error)]
pub(super) enum AdminClientError {
    #[error("{0}")]
    Setup(#[from] AppError),

    #[error("could not reach admin API at {url}: {source}")]
    Transport {
        url: String,
        #[source]
        source: reqwest::Error,
    },

    #[error("failed to read admin API response body from {url}: {source}")]
    BodyRead {
        url: String,
        #[source]
        source: reqwest::Error,
    },

    #[error("admin API request to {url} failed with status {status}: {body}")]
    Status {
        url: String,
        status: reqwest::StatusCode,
        body: String,
    },

    #[error(
        "{url} answered 401 Unauthorized: {}. Set {} or pass {}, with the value of {} on the server",
        if *.sent { "it does not accept the token that was sent" } else { "no token was sent" },
        .token.variable, .token.flag, .token.setting
    )]
    Unauthorized {
        url: String,
        sent: bool,
        token: &'static TokenKind,
    },
}

/// Where the client reads a token, and which server setting it must match.
#[derive(Debug)]
pub(super) struct TokenKind {
    variable: &'static str,
    flag: &'static str,
    setting: &'static str,
}

const READ_TOKEN: TokenKind = TokenKind {
    variable: "RUSTCDC_ADMIN_READ_TOKEN",
    flag: "--admin-read-token-file",
    setting: "admin.read_token",
};

const WRITE_TOKEN: TokenKind = TokenKind {
    variable: "RUSTCDC_ADMIN_WRITE_TOKEN",
    flag: "--admin-write-token-file",
    setting: "admin.write_token",
};

impl From<AdminClientError> for AppError {
    fn from(value: AdminClientError) -> Self {
        AppError::Http(value.to_string())
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct AdminTlsClientConfig {
    admin_ca_file: Option<PathBuf>,
    admin_client_cert_file: Option<PathBuf>,
    admin_client_key_file: Option<PathBuf>,
}

/// The admin client's tokens, resolved once before any request is sent.
#[derive(Debug, Clone, Default)]
pub(super) struct AdminAuthClientConfig {
    read_token: Option<SecretString>,
    write_token: Option<SecretString>,
}

impl From<&crate::cli::AdminTlsClientArgs> for AdminTlsClientConfig {
    fn from(value: &crate::cli::AdminTlsClientArgs) -> Self {
        Self {
            admin_ca_file: value.admin_ca_file.clone(),
            admin_client_cert_file: value.admin_client_cert_file.clone(),
            admin_client_key_file: value.admin_client_key_file.clone(),
        }
    }
}

impl AdminAuthClientConfig {
    pub(super) fn resolve(args: &crate::cli::AdminAuthClientArgs) -> Result<Self, AppError> {
        Ok(Self {
            read_token: resolve_token(args.admin_read_token_file.as_deref(), READ_TOKEN.variable)?,
            write_token: resolve_token(
                args.admin_write_token_file.as_deref(),
                WRITE_TOKEN.variable,
            )?,
        })
    }
}

/// POST a JSON body to a write-scoped admin endpoint.
///
/// Separate from `http_get` only in method, body and which token it presents — the write
/// token.
pub(super) async fn http_post_json(
    url: &str,
    body: &serde_json::Value,
    tls: &AdminTlsClientConfig,
    auth: &AdminAuthClientConfig,
) -> Result<String, AdminClientError> {
    let client = admin_http_client(std::time::Duration::from_secs(30), tls)?;

    let request = client.post(url).json(body);
    send_and_read(request, url, auth.write_token.as_ref(), &WRITE_TOKEN).await
}

async fn http_get(
    url: &str,
    tls: &AdminTlsClientConfig,
    auth: &AdminAuthClientConfig,
) -> Result<String, AdminClientError> {
    let client = admin_http_client(std::time::Duration::from_secs(5), tls)?;

    let request = client.get(url);
    send_and_read(request, url, auth.read_token.as_ref(), &READ_TOKEN).await
}

async fn send_and_read(
    mut request: reqwest::RequestBuilder,
    url: &str,
    token: Option<&SecretString>,
    kind: &'static TokenKind,
) -> Result<String, AdminClientError> {
    if let Some(token) = token {
        request = request.bearer_auth(token.expose_secret().map_err(AppError::from)?);
    }
    let response = request
        .send()
        .await
        .map_err(|e| AdminClientError::Transport {
            url: url.to_string(),
            source: e,
        })?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|e| AdminClientError::BodyRead {
            url: url.to_string(),
            source: e,
        })?;

    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(AdminClientError::Unauthorized {
            url: url.to_string(),
            sent: token.is_some(),
            token: kind,
        });
    }
    if !status.is_success() {
        return Err(AdminClientError::Status {
            url: url.to_string(),
            status,
            body,
        });
    }

    Ok(body)
}

/// The token file when given, else the variable; neither is fine (an unauthenticated
/// admin API). A blank or unreadable source is an error naming it, never its value.
fn resolve_token(file: Option<&Path>, variable: &str) -> Result<Option<SecretString>, AppError> {
    let (value, source) = match file {
        Some(path) => (
            std::fs::read_to_string(path).map_err(|e| {
                AppError::Other(format!("admin token file {}: {e}", path.display()))
            })?,
            format!("admin token file {}", path.display()),
        ),
        None => match std::env::var(variable) {
            Ok(value) => (value, variable.to_string()),
            Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(AppError::Other(format!("{variable} is not valid UTF-8")));
            }
        },
    };
    let token = value.trim();
    if token.is_empty() {
        return Err(AppError::Other(format!("{source} is empty")));
    }
    Ok(Some(SecretString::new(token)))
}

fn admin_http_client(
    timeout: std::time::Duration,
    tls: &AdminTlsClientConfig,
) -> Result<reqwest::Client, AppError> {
    let mut builder = reqwest::Client::builder().timeout(timeout);

    if let Some(ca_path) = &tls.admin_ca_file {
        let ca_bytes = std::fs::read(ca_path).map_err(|e| {
            AppError::Http(format!(
                "failed to read admin CA bundle {}: {e}",
                ca_path.display()
            ))
        })?;
        let ca = reqwest::Certificate::from_pem(&ca_bytes).map_err(|e| {
            AppError::Http(format!(
                "failed to parse admin CA bundle {} as PEM: {e}",
                ca_path.display()
            ))
        })?;
        builder = builder.add_root_certificate(ca);
    }

    match (&tls.admin_client_cert_file, &tls.admin_client_key_file) {
        (Some(cert_path), Some(key_path)) => {
            let cert_pem = std::fs::read(cert_path).map_err(|e| {
                AppError::Http(format!(
                    "failed to read admin client certificate {}: {e}",
                    cert_path.display()
                ))
            })?;
            let key_pem = std::fs::read(key_path).map_err(|e| {
                AppError::Http(format!(
                    "failed to read admin client key {}: {e}",
                    key_path.display()
                ))
            })?;
            let mut identity_pem = Vec::with_capacity(cert_pem.len() + key_pem.len() + 1);
            identity_pem.extend_from_slice(&cert_pem);
            identity_pem.push(b'\n');
            identity_pem.extend_from_slice(&key_pem);

            let identity = reqwest::Identity::from_pem(&identity_pem).map_err(|e| {
                AppError::Http(format!(
                    "failed to parse admin mTLS identity from {} and {}: {e}",
                    cert_path.display(),
                    key_path.display()
                ))
            })?;
            builder = builder.identity(identity);
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(AppError::Http(
                "both --admin-client-cert-file and --admin-client-key-file must be set for mTLS"
                    .to_string(),
            ));
        }
        _ => {}
    }

    builder
        .build()
        .map_err(|e| AppError::Http(format!("failed to build admin API client: {e}")))
}

#[cfg(test)]
mod tests {
    use super::{AdminTlsClientConfig, admin_http_client};
    use crate::cli::AdminTlsClientArgs;

    #[test]
    fn admin_http_client_requires_cert_and_key_pair_for_mtls() {
        let tls = AdminTlsClientArgs {
            admin_client_cert_file: Some("client-cert.pem".into()),
            ..Default::default()
        };

        let tls = AdminTlsClientConfig::from(&tls);
        let err = admin_http_client(std::time::Duration::from_secs(1), &tls)
            .expect_err("missing client key should fail");
        assert!(
            format!("{err}").contains("both --admin-client-cert-file and --admin-client-key-file")
        );
    }
}
