/// Redact secrets in a serialised config or status document.
///
/// A `SecretString` field already serialises as `[REDACTED]`; this catches what is not
/// typed as one: secret-named keys, header values and credentials inside URLs.
pub fn redact_secrets(json: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(json) {
        Ok(mut v) => {
            redact_value(&mut v);
            serde_json::to_string_pretty(&v).unwrap_or_else(|_| json.to_string())
        }
        Err(_) => json.to_string(),
    }
}

/// Substrings that make a field name a secret.
///
/// # What this rule is, and is not, defending
///
/// It is **not** the primary defence for configuration secrets. Every credential in the
/// schema is a `SecretString`, whose `Serialize` already emits `[REDACTED]`, so those never
/// reach this function as plaintext at all.
///
/// This is the backstop for everywhere a secret arrives as an ordinary string: a
/// `?api_key=` in a URL query (see `redact_query_secrets`), a header value, a field somebody
/// typed as `String`. Those have no type to protect them, which is why the list matters and
/// why `tests/architecture.rs::a_secret_named_setting_is_typed_as_a_secret` refuses a
/// secret-named setting that is not a `SecretString`.
const SENSITIVE_KEY_NAME_TOKENS: &[&str] = &[
    "password",
    // Not a substring of "password", and the spelling PKCS#8 and every key-generation
    // recipe actually use.
    "passphrase",
    "secret",
    "token",
    "credential",
    "api_key",
    "apikey",
    "access_key",
    "authorization",
    "private_key",
    "key_file",
];

/// Names that look sensitive and are not.
///
/// Over-redaction is a real cost, not a safe default. `GET /config` is where an operator
/// answers "which variable holds my token?" and "which identity provider am I talking
/// to?"; blanking those pushes them to read the config file off the disk instead, which is
/// worse for security, not better.
const NON_SECRET_KEY_NAME_EXCEPTIONS: &[&str] = &[
    // An OAuth token *endpoint* is a URL. Any credential inside it is stripped by the
    // value-driven URL rule, which is the right instrument for a URL — and blanking the
    // endpoint hides which identity provider the server is talking to.
    //
    // An entry for a name no token in `SENSITIVE_KEY_NAME_TOKENS` matches is a no-op, and
    // `every_redaction_exception_names_a_field_that_exists` refuses it, as it refuses an
    // entry for a field that does not exist.
    "token_endpoint",
];

/// Does this name look like it holds a secret?
///
/// Separators are normalised to `_` before matching, so the underscore-spelled tokens
/// above also catch the hyphenated and dotted spellings: `X-Api-Key` holds `api_key`.
pub fn is_sensitive_key_name(key: &str) -> bool {
    let normalised = key.to_ascii_lowercase().replace(['-', '.', ' '], "_");

    if NON_SECRET_KEY_NAME_EXCEPTIONS
        .iter()
        .any(|candidate| normalised == *candidate)
    {
        return false;
    }

    SENSITIVE_KEY_NAME_TOKENS
        .iter()
        .any(|token| normalised.contains(token))
}

/// Strip credentials out of a URL-shaped string, or return `None` if there are none.
///
/// Value-driven rather than key-driven, so a URL in a field nobody named like a secret
/// is still caught. Two carriers: userinfo (`https://user:pass@host`) and secret-named
/// query parameters (`?api_key=…`). Host, path and other parameters are kept so the
/// operator can still recognise the endpoint. A `scheme://` prefix is required, which
/// leaves free text containing `@` or `=` alone.
fn strip_url_userinfo(text: &str) -> Option<String> {
    let scheme_end = text.find("://")?;
    if scheme_end == 0
        || !text[..scheme_end]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
    {
        return None;
    }

    let authority_start = scheme_end + 3;
    let authority_end = text[authority_start..]
        .find(['/', '?', '#'])
        .map_or(text.len(), |offset| authority_start + offset);

    let mut changed = false;
    let mut redacted = String::with_capacity(text.len());
    redacted.push_str(&text[..authority_start]);

    match text[authority_start..authority_end].rfind('@') {
        Some(at) => {
            changed = true;
            redacted.push_str("[REDACTED]");
            redacted.push_str(&text[authority_start + at..authority_end]);
        }
        None => redacted.push_str(&text[authority_start..authority_end]),
    }

    let rest = &text[authority_end..];
    match redact_query_secrets(rest) {
        Some(scrubbed) => {
            changed = true;
            redacted.push_str(&scrubbed);
        }
        None => redacted.push_str(rest),
    }

    changed.then_some(redacted)
}

/// Redact the values of secret-looking query parameters, or `None` if there are none.
///
/// `rest` is everything from the first `/`, `?` or `#` onwards, so the fragment is
/// carried through untouched — a fragment is never sent to the server and splitting on
/// it keeps `?` inside a fragment from being read as a query.
fn redact_query_secrets(rest: &str) -> Option<String> {
    let query_start = rest.find('?')?;
    let (before, query_and_fragment) = rest.split_at(query_start + 1);
    let (query, fragment) = match query_and_fragment.find('#') {
        Some(index) => query_and_fragment.split_at(index),
        None => (query_and_fragment, ""),
    };

    let mut changed = false;
    let mut out = String::with_capacity(rest.len());
    out.push_str(before);

    for (index, pair) in query.split('&').enumerate() {
        if index > 0 {
            out.push('&');
        }
        match pair.split_once('=') {
            Some((name, _)) if is_sensitive_key_name(name) => {
                changed = true;
                out.push_str(name);
                out.push_str("=[REDACTED]");
            }
            _ => out.push_str(pair),
        }
    }

    out.push_str(fragment);
    changed.then_some(out)
}

/// Redact credentials from prose: an error message, a log line, anything not shaped as a
/// configuration document.
///
/// [`strip_url_userinfo`] expects the whole string to be one URL, so a message such as
/// `connection to postgres://cdc:pw@db:5432/app failed` passed through it untouched. This
/// applies the same rules to each whitespace-separated token instead: a token holding a URL
/// loses its userinfo and its secret-named query values, and a bare `name=value` token whose
/// name looks secret (a libpq `password=…`) loses its value.
pub fn redact_free_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for token in text.split_inclusive(char::is_whitespace) {
        let (word, space) = token.split_at(token.trim_end().len());
        out.push_str(&redact_token(word));
        out.push_str(space);
    }
    out
}

fn redact_token(word: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    if let Some(scheme_end) = word.find("://") {
        // The scheme starts after whatever wraps the URL in prose: a quote, a parenthesis.
        let start = word[..scheme_end]
            .char_indices()
            .rev()
            .take_while(|(_, c)| c.is_ascii_alphanumeric() || "+-.".contains(*c))
            .last()
            .map_or(scheme_end, |(index, _)| index);
        return match strip_url_userinfo(&word[start..]) {
            Some(stripped) => Cow::Owned(format!("{}{stripped}", &word[..start])),
            None => Cow::Borrowed(word),
        };
    }
    if let Some((name, _)) = word.split_once('=') {
        let bare = name.trim_start_matches(|c: char| !c.is_ascii_alphanumeric());
        if !bare.is_empty() && is_sensitive_key_name(bare) {
            return Cow::Owned(format!("{name}=[REDACTED]"));
        }
    }
    Cow::Borrowed(word)
}

fn redact_value(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                if is_sensitive_key_name(key) {
                    redact_whole(value);
                } else if key == "headers"
                    && let serde_json::Value::Object(headers) = value
                {
                    // Any header can be a credential, and no list of names knows which.
                    headers.values_mut().for_each(redact_whole);
                } else {
                    redact_value(value);
                }
            }
        }
        serde_json::Value::String(text) => {
            if let Some(stripped) = strip_url_userinfo(text) {
                *text = stripped;
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(redact_value),
        _ => {}
    }
}

/// Fail closed: an object or array is replaced as a whole.
fn redact_whole(value: &mut serde_json::Value) {
    if !value.is_null() {
        *value = serde_json::Value::String("[REDACTED]".to_string());
    }
}

#[cfg(test)]
mod tests {

    /// `SecretString` is the primary defence and the name rules are the backstop — so the
    /// backstop is tested on the shape it actually guards: a secret that reaches the
    /// redactor as an ordinary string, with no type to protect it. `passphrase` is the
    /// case worth pinning — it is the spelling PKCS#8 uses and contains no other token.
    #[test]
    fn a_secret_carried_as_a_plain_string_is_still_redacted() {
        let out = super::redact_secrets(
            r#"{"auth":{"passphrase":"hunter2","private_key":"PEM","access_key":"AKIA"}}"#,
        );
        for leaked in ["hunter2", "PEM", "AKIA"] {
            assert!(
                !out.contains(leaked),
                "a secret-named plain string must not survive redaction: {out}"
            );
        }
    }

    /// Over-redaction is a cost, not a safe default: `GET /config` is where an operator
    /// answers "which identity provider am I talking to?".
    #[test]
    fn a_token_endpoint_survives_redaction() {
        let out = super::redact_secrets(
            r#"{"oidc":{"token_endpoint":"https://idp.example.com/oauth2/v1/token"}}"#,
        );
        assert!(
            out.contains("https://idp.example.com/oauth2/v1/token"),
            "{out}"
        );
    }

    /// A credential *inside* an otherwise-visible endpoint is still stripped — the value
    /// rule is what covers a URL, which is why the endpoint's name does not need to.
    #[test]
    fn an_endpoint_that_carries_a_credential_is_still_scrubbed() {
        let out = super::redact_secrets(
            r#"{"oidc":{"token_endpoint":"https://user:pw@idp.example.com/token?api_key=SEKRIT"}}"#,
        );
        assert!(!out.contains("pw@"), "userinfo must go: {out}");
        assert!(
            !out.contains("SEKRIT"),
            "a secret query parameter must go: {out}"
        );
        assert!(
            out.contains("idp.example.com"),
            "but the host must stay, or the snapshot is unreadable: {out}"
        );
    }

    /// Any header can carry a credential, so no header value is shown, on any sink.
    #[test]
    fn every_header_value_is_redacted_on_every_sink() {
        let headers = serde_json::json!({
            "X-Vault-Token": "sentinel-1", "Cookie": "sentinel-2",
            "X-Functions-Key": "sentinel-3", "X-Tenant": "sentinel-4",
        });
        let out = super::redact_secrets(
            &serde_json::json!({
                "sink": {"headers": headers, "sinks": [{"headers": headers}]},
                "sinks": [{"name": "a", "headers": headers}],
            })
            .to_string(),
        );
        assert!(!out.contains("sentinel"), "{out}");
        assert_eq!(
            out.matches("X-Functions-Key").count(),
            3,
            "names stay: {out}"
        );
    }

    use serde_json::Value;

    use super::{NON_SECRET_KEY_NAME_EXCEPTIONS, SENSITIVE_KEY_NAME_TOKENS, redact_secrets};

    /// A credential embedded in a URL must not survive redaction.
    ///
    /// The loader now rejects userinfo in `sink.http.url` outright, so this is the
    /// second of two layers. It exists because the first layer is a validation rule
    /// that a future URL-bearing field could simply forget to call, and because
    /// `url` is matched by neither the sensitive-path list nor the key-name tokens —
    /// which is exactly how the value reached `/status` verbatim.
    #[test]
    fn url_userinfo_is_stripped_wherever_it_appears() {
        let input = serde_json::json!({
            "sink": { "url": "https://admin:hunter2@api.example.com/events" },
            "nested": { "list": ["mysql://root:toor@db:3306/app"] },
            "no_scheme_no_touch": "contact ops@example.com about this table",
            "plain_endpoint": "https://api.example.com/events",
        })
        .to_string();

        let out = redact_secrets(&input);
        assert!(
            !out.contains("hunter2") && !out.contains("toor"),
            "credentials survived redaction: {out}"
        );

        let v: Value = serde_json::from_str(&out).expect("valid redacted json");
        assert_eq!(
            v["sink"]["url"],
            "https://[REDACTED]@api.example.com/events"
        );
        assert_eq!(v["nested"]["list"][0], "mysql://[REDACTED]@db:3306/app");
        assert_eq!(
            v["no_scheme_no_touch"], "contact ops@example.com about this table",
            "a bare @ without a scheme is not a URL and must not be rewritten"
        );
        assert_eq!(
            v["plain_endpoint"], "https://api.example.com/events",
            "a URL without userinfo must be left exactly as it was"
        );
    }

    /// A credential in a URL **query string** must not survive either.
    ///
    /// The loader rejects userinfo in `sink.http.url` outright, so the query string is
    /// the only place a credential can actually reach that field — and it is how webhook
    /// and ingest endpoints normally carry one. Neither the sensitive-path list nor the
    /// key-name tokens see inside a URL, so `/status` returned these verbatim to any
    /// read-scoped token.
    #[test]
    fn url_query_string_credentials_are_stripped() {
        let input = serde_json::json!({
            "sink": { "url": "https://api.example.com/events?api_key=hunter2&region=eu" },
            "webhook": { "url": "https://hooks.example.com/x?token=t0ps3cret" },
            "both": { "url": "https://u:p@api.example.com/e?access_token=abc#frag" },
            "harmless": { "url": "https://api.example.com/events?region=eu&page=2" },
        })
        .to_string();

        let out = redact_secrets(&input);
        assert!(
            !out.contains("hunter2") && !out.contains("t0ps3cret") && !out.contains("abc"),
            "a query-string credential survived redaction: {out}"
        );

        let v: Value = serde_json::from_str(&out).expect("valid redacted json");
        assert_eq!(
            v["sink"]["url"], "https://api.example.com/events?api_key=[REDACTED]&region=eu",
            "the non-secret parameters must survive, or the snapshot stops being useful"
        );
        assert_eq!(
            v["webhook"]["url"],
            "https://hooks.example.com/x?token=[REDACTED]"
        );
        assert_eq!(
            v["both"]["url"], "https://[REDACTED]@api.example.com/e?access_token=[REDACTED]#frag",
            "userinfo and query credentials are independent carriers; both go"
        );
        assert_eq!(
            v["harmless"]["url"], "https://api.example.com/events?region=eu&page=2",
            "a URL with no credential must come back byte-identical"
        );
    }

    /// Redact a genuine `AppConfig`, not a hand-written JSON literal.
    ///
    /// Every other test in this module asserts against a fixture somebody typed, which
    /// is why the flat-shape drift went unnoticed for so long. This one serialises the
    /// real struct through the real snapshot function, so a schema change that moves a
    /// secret shows up here instead of in production.
    #[test]
    fn redacts_a_real_app_config() {
        const SECRET: &str = "unmistakable-secret-value-9f3a";

        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = crate::commands::minimal_config_for_tests(
            dir.path().to_path_buf(),
            crate::config::schema::StateBackend::LocalFs,
        );

        // Three different carriers, three different rules: a `SecretString` (redacted by
        // its own `Serialize`), a header map entry (redacted by name within
        // `sink.headers`), and a URL userinfo (redacted by value). If any one rule
        // regresses, this fails.
        config.sink = serde_json::from_value(serde_json::json!({
            "type": "http",
            "url": format!("https://svc:{SECRET}@api.example.com/events"),
            "bearer_token": SECRET,
            "headers": { "authorization": format!("Bearer {SECRET}") },
        }))
        .expect("http sink config");
        for field in [
            &mut config.admin.read_token,
            &mut config.admin.write_token,
            &mut config.admin.audit_signing_key,
            &mut config.admin.audit_ip_salt,
        ] {
            *field = Some(rustcdc::SecretString::new(SECRET));
        }
        config.state.offset.backend = crate::config::state::StateBackend::Postgresql(
            serde_json::from_value(serde_json::json!({
                "url": format!("postgres://state:{SECRET}@db.example.com/state"),
            }))
            .expect("postgres state config"),
        );
        config.registries.insert(
            "prod".to_string(),
            serde_json::from_value(serde_json::json!({
                "url": "https://registry.example.com",
                "oidc": {
                    "token_endpoint": "https://idp.example.com/token",
                    "client_id": "rustcdc",
                    "client_secret": SECRET,
                },
            }))
            .expect("registry config"),
        );

        let snapshot = redact_secrets(
            &serde_json::to_string_pretty(&config).expect("serialise the real config"),
        );

        assert!(
            !snapshot.contains(SECRET),
            "a secret from the real AppConfig survived redaction:\n{snapshot}"
        );
        assert!(
            snapshot.contains("[REDACTED]"),
            "the snapshot must show that redaction ran at all"
        );
    }

    /// Every redaction exception must correspond to a field that still exists: a stale one is
    /// inherited by the next field to take the name.
    ///
    /// `tests/architecture.rs::a_secret_named_setting_is_typed_as_a_secret` holds the other half,
    /// that a secret-named setting is a `SecretString`.
    #[test]
    fn every_redaction_exception_names_a_field_that_exists() {
        let sources = [
            include_str!("config/schema.rs"),
            include_str!("config/sink.rs"),
            include_str!("config/source.rs"),
            include_str!("config/state.rs"),
            include_str!("config/registry.rs"),
            include_str!("config/dlq.rs"),
            include_str!("config/pipeline.rs"),
            // The signed token manifest is serialised JSON too, and `public_key_hex` /
            // `signature_hex` live only here — the first version of this guard looked at
            // `src/config/**` alone and reported them as stale.
            include_str!("token_manifest_policy.rs"),
        ];

        for exception in NON_SECRET_KEY_NAME_EXCEPTIONS {
            let declared = sources
                .iter()
                .any(|src| src.contains(&format!("{exception}:")));
            assert!(
                declared,
                "`{exception}` is exempted from redaction but no configuration field \
                 declares it. Remove the entry — the next field to take that name would \
                 inherit the exemption silently."
            );
        }

        // And the exceptions must actually be doing work: each one must be a name the
        // token rule would otherwise catch.
        for exception in NON_SECRET_KEY_NAME_EXCEPTIONS {
            let normalised = exception.to_ascii_lowercase();
            assert!(
                SENSITIVE_KEY_NAME_TOKENS
                    .iter()
                    .any(|token| normalised.contains(token)),
                "`{exception}` is on the exception list but no token would have matched it, \
                 so the entry changes nothing. Remove it."
            );
        }
    }

    #[test]
    fn credentials_inside_prose_are_redacted() {
        let text = "runtime_poll_error: connecting to postgres://cdc:hunter2@db:5432/app?sslpassword=s3 \
                    failed ('https://u:p@api.example.com/x?api_key=k1&page=2'), dsn host=db password=pw2";
        let out = super::redact_free_text(text);
        for secret in ["hunter2", "s3 ", "u:p@", "k1", "pw2"] {
            assert!(!out.contains(secret), "{secret} survived: {out}");
        }
        for kept in [
            "runtime_poll_error",
            "db:5432/app",
            "api.example.com/x",
            "page=2",
            "host=db",
        ] {
            assert!(out.contains(kept), "{kept} was lost: {out}");
        }
        assert_eq!(
            super::redact_free_text("nothing to see here"),
            "nothing to see here"
        );
    }
}
