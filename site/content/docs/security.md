+++
title = "Security model"
description = "rustcdc security: TLS by default on every connection, SCRAM authentication, secrets from env or files, the WASM sandbox, and suppressed advisories."
weight = 120
+++

rustcdc encrypts every connection with TLS by default, refuses credentials written into its
config file, runs transforms in a WebAssembly sandbox, contains no `unsafe` code, and gates
every pull request on `cargo deny`. This page lists those defaults and the dependency
advisories that are still suppressed, with the reason for each.

## Is every connection encrypted? {#transport-defaults}

- **All connectors default to TLS.** Plaintext requires the explicit escape hatch
  `TransportConfig::plaintext()`, which is documented as unsuitable for production.
- Private-CA and mutual-TLS deployments are supported directly through
  `TransportConfig::tls_with_ca_cert_path(...)` and `TransportConfig::mtls(...)`. Neither
  requires a Cargo feature, so the secure path is never the one behind a flag.
- `allow_invalid_hostnames` is deliberately **not** wired to tiberius' `trust_cert()` for
  SQL Server. `trust_cert()` disables the entire chain check, which is a strictly larger
  concession than relaxing hostname verification; conflating the two would silently
  discard the operator's configured CA.
- **PostgreSQL sets `sslmode=require` whenever the transport is TLS**, rather than
  `tokio-postgres`'s default `prefer`, which falls back to plaintext when the server refuses
  SSL. Both connections a PostgreSQL stream opens (SQL and replication) build their rustls
  configuration from the same `TransportConfig`. A server that refuses TLS fails the connection.

## How does rustcdc authenticate to PostgreSQL? {#authentication-code-this-crate-owns}

The PostgreSQL replication transport authenticates itself (`source::postgres::wire::auth`),
because `tokio-postgres` cannot open a replication connection. That puts a **SCRAM-SHA-256
implementation inside this crate**:

- **SCRAM-SHA-256** (RFC 5802 / RFC 7677) is the primary method. `Hi`, the client proof and
  the server signature are each asserted against the published RFC 7677 test vectors, not
  against themselves.
- **The server signature is verified**, in constant time, so the server is authenticated to
  the client as well as the reverse.
- **The server nonce is checked to extend the client nonce**, which is what makes a
  replayed or substituted server-first message fail. The client nonce is 24 bytes from
  rustls's CSPRNG, so there is one secure random source to audit rather than two.
- **`SCRAM-SHA-256-PLUS` (TLS channel binding) is not implemented.** The residual risk is a
  downgrade: an attacker positioned to intercept could advertise only `SCRAM-SHA-256`. That
  position already requires a certificate chaining to a trusted root for the right hostname,
  since verification is on by default and cannot be disabled on this connector. When a
  server advertises `-PLUS` the connector logs that a stronger mechanism was available, so
  the downgrade is not silent. A server that offers *only* `-PLUS` is refused with an error
  naming `WalTransport::SqlPeek`, which authenticates through `tokio-postgres`.
- **The iteration count is capped, and the derivation runs off the caller's executor.** The
  server chooses the count, and the client pays for it: `i=4294967295` would cost minutes to
  hours of CPU per connection attempt. Counts above **1,000,000** (about 250× PostgreSQL's
  default of 4096) are refused with an error naming the setting to change. The derivation runs
  on a blocking worker so it cannot stall the embedder's Tokio runtime.
- **MD5** is supported because servers still run it, and logs a warning each time: the
  stored digest is a password equivalent, and PostgreSQL has deprecated the method.
- **Cleartext** is refused unless the transport is TLS.

### How are outbound webhooks signed? {#outbound-webhook-signing}

The HTTP sink signs every request to
[Standard Webhooks](https://www.standardwebhooks.com/): HMAC-SHA256 (`v1`) or ed25519
(`v1a`) over `{id}.{timestamp}.{payload}`. Correctness is pinned against the
specification's published test vector, so the check is interoperability with receiver
libraries rather than self-consistency.

- **The signed bytes are the sent bytes** — one `Bytes` buffer reaches both the signer and
  the HTTP client, so no re-serialisation can slip between them.
- **Each attempt is signed afresh**, because the timestamp is inside the signature and
  receivers reject one outside their tolerance.
- **Signing keys must be secret references.** A literal `key` is refused at load; a leaked
  one lets anyone forge events as this pipeline.
- **A key with the wrong scheme's prefix is refused** — an ed25519 private key is a valid
  HMAC secret and would otherwise sign requests nothing could verify.

Prefer ed25519 whenever the receiver is not you: it holds only the public half, so a
compromised receiver cannot forge events back.

## How are secrets handled? {#secrets}

- The server's config file holds every secret as a reference, `{ env = "VAR" }` or
  `{ file = "path" }` (a mounted Kubernetes or Docker secret). The rule follows the field's
  type, not a list, so a secret field added later is covered: a literal in any of them is
  refused at load, naming the key and not the value.
- A schema registry with an `[oidc]` block obtains and renews its own bearer tokens over
  `https://` only; a token endpoint's error is reported by its OAuth `error` fields, never its
  response body. Redirects are not followed, so the client secret goes to the configured
  endpoint and nowhere else.
- Passwords and connection secrets are held in `SecretString`, which zeroizes on drop and
  redacts in `Debug` output.
- The webhook signer's `Debug` prints its scheme and key *count*, never key material.
- Structured log events redact credential-bearing fields. `tests/logging_structured.rs`
  asserts that a connection error carrying a JWT does not reproduce it in the log line.

## How is a WASM transform sandboxed? {#wasm-sandbox}

A transform runs in wasmtime 51 as a core WebAssembly module, with a per-call timeout and a
memory limit ([WASM transform SDK](@/docs/wasm-transform-sdk.md)). wasmtime is built without the
component model, GC, threads and stack switching: a transform needs none of them, and they
carried most of wasmtime's 2026 advisories.

## Which dependency policy does CI enforce? {#dependency-policy}

`cargo deny check` runs in the `policy-gate` CI job and gates every pull request across
advisories, licenses, bans and sources. The graph is resolved with `all-features = true`, so
every optional dependency (wasmtime, the crypto stack, mysql_async, tiberius) is scanned.
Every advisory suppression in `deny.toml` carries the RUSTSEC ID, the package chain, and the
reason it cannot be fixed.

## Which TLS stack does rustcdc use? {#one-tls-stack-in-every-build}

Every TLS connection rustcdc makes — every source including SQL Server, every sink, the schema
registries and the admin listener — goes through one `rustls` 0.23 and one `rustls-webpki`. A
test asserts it against the resolved dependency graph of both the default build and the
`--all-features` build the container image is made from, so a dependency that adds a second
stack fails the build rather than shipping.

The crypto backend under it is `aws-lc-rs`, which negotiates post-quantum key exchange. The
server installs it as the process default at startup; the library uses it unless you install
another default.

## Which advisories does `deny.toml` suppress? {#what-deny-toml-still-suppresses}

Four, none in a path that handles untrusted TLS or decrypts anything:

| Advisory | Crate | Where | Why it stays |
|---|---|---|---|
| [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436) | `paste` | Proc-macro, compile time only | No fixed release exists |
| [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071) | `rsa` 0.9 | Azure Blob request signing, through OpenDAL | A timing side-channel in RSA *decryption*; signing does not decrypt. Clears when the signer moves to `rsa` 0.10 |
| [RUSTSEC-2026-0440](https://rustsec.org/advisories/RUSTSEC-2026-0440) | `astral-tokio-tar` | `testcontainers`, a dev-dependency | Unmaintained notice; in no published crate and no image |
| [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543) | `chrono` | The Iceberg sink's Arrow and Parquet stack | Unmaintained notice, no advisory against its code; rustcdc's own code does not use it |

## How do I report a vulnerability? {#reporting}

Report suspected vulnerabilities in rustcdc itself through the repository's private
security advisory channel rather than a public issue. The repository's
[`SECURITY.md`](https://github.com/hupe1980/rustcdc/blob/main/SECURITY.md) says what to include
and what happens next.

## Does rustcdc contain `unsafe` code? {#no-unsafe-code}

No. Every library and binary in the repository declares `#![forbid(unsafe_code)]`, and a test
fails the build if one drops it or if `unsafe` appears anywhere in the repository's Rust, tests
included. Dependencies can still contain memory-safety bugs; the dependency policy above is
what bounds those.
